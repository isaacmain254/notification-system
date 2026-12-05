//go:build integration

package http_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/isaacmain254/notification-system/internal/applications"
	"github.com/isaacmain254/notification-system/internal/database"
	"github.com/isaacmain254/notification-system/internal/database/sqlc"
	"github.com/isaacmain254/notification-system/internal/events"
	apphttp "github.com/isaacmain254/notification-system/internal/http"
)

func TestNotificationManagementAPIEndToEnd(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to a dedicated database with migrations applied")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	repo := database.NewRepository(pool)
	key, err := applications.GenerateAPIKey()
	if err != nil {
		t.Fatal(err)
	}
	otherKey, err := applications.GenerateAPIKey()
	if err != nil {
		t.Fatal(err)
	}
	suffix := fmt.Sprintf("management-http-%d", time.Now().UnixNano())
	app, err := repo.CreateApplication(ctx, "management HTTP", applications.HashAPIKey(key))
	if err != nil {
		t.Fatal(err)
	}
	otherApp, err := repo.CreateApplication(ctx, "management HTTP other", applications.HashAPIKey(otherKey))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupManagementApp(pool, app.ID)
		cleanupManagementApp(pool, otherApp.ID)
	})
	recipient, err := repo.UpsertRecipient(ctx, sqlc.UpsertRecipientParams{
		ApplicationID: app.ID, ExternalUserID: suffix,
		Email: pgtype.Text{String: "management@example.test", Valid: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	event, err := repo.CreateEvent(ctx, sqlc.CreateEventParams{
		ApplicationID: app.ID, RecipientID: recipient.ID,
		EventType: "management.created", IdempotencyKey: suffix,
		Payload: []byte(`{"record_id":"record-1"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	emailTemplate, err := repo.CreateManagedTemplate(ctx, app.ID, "management.created", "email",
		pgtype.Text{String: "Test", Valid: true}, "Email body")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.CreateManagedTemplate(ctx, app.ID, "management.created", "inapp", pgtype.Text{}, "In-app body"); err != nil {
		t.Fatal(err)
	}
	emailNotification, err := repo.CreateNotification(ctx, sqlc.CreateNotificationParams{
		EventID: event.ID, RecipientID: recipient.ID, Channel: "email", Status: "failed",
		RenderedSubject: pgtype.Text{String: "Test", Valid: true}, RenderedBody: "Email body",
	})
	if err != nil {
		t.Fatal(err)
	}
	inAppNotification, err := repo.CreateNotification(ctx, sqlc.CreateNotificationParams{
		EventID: event.ID, RecipientID: recipient.ID, Channel: "inapp", Status: "pending",
		RenderedBody: "In-app body",
	})
	if err != nil {
		t.Fatal(err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	router := apphttp.NewRouter(repo, events.NewService(repo), logger, repo)
	send := func(method, path, body, apiKey string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("X-API-Key", apiKey)
		res := httptest.NewRecorder()
		router.ServeHTTP(res, req)
		return res
	}
	eventID := integrationUUID(event.ID)
	templateID := integrationUUID(emailTemplate.ID)
	emailID := integrationUUID(emailNotification.ID)
	inAppID := integrationUUID(inAppNotification.ID)
	externalUser := "?external_user_id=" + suffix

	if got := send(http.MethodGet, "/ready", "", ""); got.Code != http.StatusOK {
		t.Fatalf("readiness status = %d, want 200", got.Code)
	}
	if got := send(http.MethodGet, "/api/v1/events/"+eventID, "", key); got.Code != http.StatusOK || !strings.Contains(got.Body.String(), "management.created") {
		t.Fatalf("event lookup = (%d, %s)", got.Code, got.Body.String())
	}
	if got := send(http.MethodGet, "/api/v1/events/"+eventID, "", otherKey); got.Code != http.StatusNotFound {
		t.Fatalf("cross-application event status = %d, want 404", got.Code)
	}
	if got := send(http.MethodGet, "/api/v1/templates?event_type=management.created", "", key); got.Code != http.StatusOK || !strings.Contains(got.Body.String(), templateID) {
		t.Fatalf("template list = (%d, %s)", got.Code, got.Body.String())
	}
	if got := send(http.MethodGet, "/api/v1/templates/"+templateID, "", key); got.Code != http.StatusOK {
		t.Fatalf("template detail status = %d, want 200", got.Code)
	}
	if got := send(http.MethodPost, "/api/v1/templates", `{"event_type":"management.created","channel":"email","body":"duplicate"}`, key); got.Code != http.StatusConflict {
		t.Fatalf("duplicate template status = %d, want 409", got.Code)
	}
	if got := send(http.MethodPatch, "/api/v1/templates/"+templateID, `{"body":"Updated body","is_active":false}`, key); got.Code != http.StatusOK || !strings.Contains(got.Body.String(), `"is_active":false`) {
		t.Fatalf("template patch = (%d, %s)", got.Code, got.Body.String())
	}
	if got := send(http.MethodDelete, "/api/v1/templates/"+templateID, "", key); got.Code != http.StatusNoContent {
		t.Fatalf("template deactivate status = %d, want 204", got.Code)
	}
	if got := send(http.MethodGet, "/api/v1/templates/"+templateID, "", otherKey); got.Code != http.StatusNotFound {
		t.Fatalf("cross-application template status = %d, want 404", got.Code)
	}

	listPath := "/api/v1/notifications" + externalUser + "&channel=inapp&status=pending&limit=5&offset=0"
	listed := send(http.MethodGet, listPath, "", key)
	if listed.Code != http.StatusOK || !strings.Contains(listed.Body.String(), inAppID) || !strings.Contains(listed.Body.String(), `"total":1`) {
		t.Fatalf("notification list = (%d, %s)", listed.Code, listed.Body.String())
	}
	if got := send(http.MethodGet, "/api/v1/notifications/"+inAppID+externalUser, "", key); got.Code != http.StatusOK {
		t.Fatalf("notification detail status = %d, want 200", got.Code)
	}
	read := send(http.MethodPatch, "/api/v1/notifications/"+inAppID+"/read"+externalUser, "", key)
	if read.Code != http.StatusOK || !strings.Contains(read.Body.String(), `"read_at"`) {
		t.Fatalf("mark read = (%d, %s)", read.Code, read.Body.String())
	}
	if got := send(http.MethodPatch, "/api/v1/notifications/"+emailID+"/read"+externalUser, "", key); got.Code != http.StatusNotFound {
		t.Fatalf("mark email read status = %d, want 404", got.Code)
	}
	retried := send(http.MethodPost, "/api/v1/notifications/"+emailID+"/retry"+externalUser, "", key)
	if retried.Code != http.StatusAccepted || !strings.Contains(retried.Body.String(), `"status":"pending"`) {
		t.Fatalf("manual retry = (%d, %s)", retried.Code, retried.Body.String())
	}
	if got := send(http.MethodPost, "/api/v1/notifications/"+emailID+"/retry"+externalUser, "", key); got.Code != http.StatusConflict {
		t.Fatalf("repeat manual retry status = %d, want 409", got.Code)
	}
	if got := send(http.MethodGet, "/api/v1/notifications/"+inAppID+externalUser, "", otherKey); got.Code != http.StatusNotFound {
		t.Fatalf("cross-application notification status = %d, want 404", got.Code)
	}
}

func cleanupManagementApp(pool *pgxpool.Pool, applicationID pgtype.UUID) {
	ctx := context.Background()
	_, _ = pool.Exec(ctx, `DELETE FROM outbox_messages WHERE aggregate_id IN (
		SELECT id FROM events WHERE application_id = $1
		UNION SELECT n.id FROM notifications n JOIN events e ON e.id = n.event_id WHERE e.application_id = $1
	)`, applicationID)
	_, _ = pool.Exec(ctx, "DELETE FROM applications WHERE id = $1", applicationID)
}

func integrationUUID(id pgtype.UUID) string {
	b := id.Bytes
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
