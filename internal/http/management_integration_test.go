//go:build integration

package http_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/isaacmain254/notification-system/internal/applications"
	"github.com/isaacmain254/notification-system/internal/config"
	"github.com/isaacmain254/notification-system/internal/database"
	"github.com/isaacmain254/notification-system/internal/database/sqlc"
	"github.com/isaacmain254/notification-system/internal/delivery"
	"github.com/isaacmain254/notification-system/internal/delivery/providers/sms"
	"github.com/isaacmain254/notification-system/internal/events"
	apphttp "github.com/isaacmain254/notification-system/internal/http"
	"github.com/isaacmain254/notification-system/internal/messaging"
	"github.com/isaacmain254/notification-system/internal/observability"
	testintegration "github.com/isaacmain254/notification-system/internal/testsupport/integration"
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
	t.Cleanup(pool.Close)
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

type testEmailProvider struct{}

func (testEmailProvider) Name() string { return "integration-email" }

func (testEmailProvider) Send(ctx context.Context, message delivery.EmailMessage) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if message.To == "" || message.NotificationID == "" {
		return "", fmt.Errorf("email message is missing recipient or notification ID")
	}
	return "accepted-" + message.NotificationID, nil
}

func TestFullEventProcessingAndDeliveryFlow(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL or run integration tests with Testcontainers enabled")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	repo := database.NewRepository(pool)

	brokerURL := os.Getenv("TEST_RABBITMQ_URL")
	if brokerURL == "" {
		endpoint, stop, err := testintegration.StartRabbitMQ(ctx)
		if err != nil {
			t.Fatal(err)
		}
		brokerURL = endpoint
		t.Cleanup(func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cleanupCancel()
			if err := stop(cleanupCtx); err != nil {
				t.Errorf("stop RabbitMQ test container: %v", err)
			}
		})
	}
	broker, err := url.Parse(brokerURL)
	if err != nil {
		t.Fatalf("parse test RabbitMQ URL: %v", err)
	}
	host, portText, err := net.SplitHostPort(broker.Host)
	if err != nil {
		t.Fatalf("split test RabbitMQ address: %v", err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("parse RabbitMQ port: %v", err)
	}
	username, password := "", ""
	if broker.User != nil {
		username = broker.User.Username()
		password, _ = broker.User.Password()
	}
	rabbitConfig := config.RabbitmqConfig{
		Host: host, Port: port, User: username, Password: password,
		Prefetch: 10, BatchSize: 20, DeliveryRetryDelays: []time.Duration{time.Second},
		MaxDeliveryAttempts: 2,
	}

	key, err := applications.GenerateAPIKey()
	if err != nil {
		t.Fatal(err)
	}
	suffix := fmt.Sprintf("full-flow-%d", time.Now().UnixNano())
	app, err := repo.CreateApplication(ctx, "full-flow integration", applications.HashAPIKey(key))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanupManagementApp(pool, app.ID) })

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	metrics := observability.NewMetrics()
	router := apphttp.NewRouterWithMetrics(repo, events.NewService(repo), logger, metrics, repo)
	send := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		req.Header.Set("X-API-Key", key)
		if method == http.MethodPost && path == "/api/v1/events" {
			req.Header.Set("Idempotency-Key", suffix)
		}
		res := httptest.NewRecorder()
		router.ServeHTTP(res, req)
		return res
	}
	templates := []string{
		`{"event_type":"phase9.completed","channel":"email","subject":"Order {{.Data.order_id}}","body":"<p>{{.Data.order_id}}</p>"}`,
		`{"event_type":"phase9.completed","channel":"sms","body":"Order {{.Data.order_id}}"}`,
		`{"event_type":"phase9.completed","channel":"inapp","body":"Order {{.Data.order_id}}"}`,
	}
	for _, body := range templates {
		if response := send(http.MethodPost, "/api/v1/templates", body); response.Code != http.StatusCreated {
			t.Fatalf("create e2e template status = %d, body=%s", response.Code, response.Body.String())
		}
	}

	processor := events.NewEventProcessorWithLogger(repo, logger, metrics)
	deliveryService := delivery.NewServiceWithPolicy(
		repo, testEmailProvider{}, sms.NewMockProvider(logger), 2*time.Second,
		delivery.RetryPolicy{MaxAttempts: 2, Delays: []time.Duration{time.Second}}, logger, metrics,
	)
	workerCtx, stopWorkers := context.WithCancel(ctx)
	defer stopWorkers()
	results := make(chan error, 4)
	go func() {
		results <- messaging.RunOutboxPublisher(workerCtx, rabbitConfig, repo, 20, logger, metrics)
	}()
	go func() {
		results <- messaging.RunEventConsumer(workerCtx, rabbitConfig, processor, 10, logger)
	}()
	go func() {
		results <- delivery.RunConsumer(workerCtx, rabbitConfig, "email", deliveryService, 10, logger, metrics)
	}()
	go func() {
		results <- delivery.RunConsumer(workerCtx, rabbitConfig, "sms", deliveryService, 10, logger, metrics)
	}()

	eventBody := fmt.Sprintf(
		`{"event_type":"phase9.completed","recipient":{"external_user_id":%q,"email":"flow@example.test","phone":"+254700000003"},"data":{"order_id":"ORD-PHASE9"}}`,
		suffix,
	)
	accepted := send(http.MethodPost, "/api/v1/events", eventBody)
	if accepted.Code != http.StatusAccepted {
		t.Fatalf("submit e2e event status = %d, body=%s", accepted.Code, accepted.Body.String())
	}
	var acceptedBody struct {
		EventID string `json:"event_id"`
	}
	if err := json.Unmarshal(accepted.Body.Bytes(), &acceptedBody); err != nil {
		t.Fatal(err)
	}

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	flowTimeout := time.NewTimer(25 * time.Second)
	defer flowTimeout.Stop()
	for {
		var eventStatus string
		var notifications, delivered, attempts int
		err := pool.QueryRow(ctx, `SELECT status FROM events WHERE id=$1`, acceptedBody.EventID).Scan(&eventStatus)
		if err == nil {
			err = pool.QueryRow(ctx, `
				SELECT count(*), count(*) FILTER (WHERE status='delivered')
				FROM notifications WHERE event_id=$1`, acceptedBody.EventID).Scan(&notifications, &delivered)
		}
		if err == nil {
			err = pool.QueryRow(ctx, `
				SELECT count(*) FROM delivery_attempts a
				JOIN notifications n ON n.id=a.notification_id
				WHERE n.event_id=$1`, acceptedBody.EventID).Scan(&attempts)
		}
		if err == nil && eventStatus == "processed" && notifications == 3 && delivered == 2 && attempts == 2 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("end-to-end flow timed out: event=%q notifications=%d delivered=%d attempts=%d; last error=%v",
				eventStatus, notifications, delivered, attempts, err)
		case workerErr := <-results:
			if workerErr == nil {
				t.Fatal("worker stopped unexpectedly before end-to-end flow completed")
			}
			t.Fatalf("worker failed during end-to-end flow: %v", workerErr)
		case <-flowTimeout.C:
			t.Fatalf("end-to-end flow timed out: event=%q notifications=%d delivered=%d attempts=%d; last error=%v",
				eventStatus, notifications, delivered, attempts, err)
		case <-ticker.C:
		}
	}

	notificationList := send(http.MethodGet,
		"/api/v1/notifications?external_user_id="+url.QueryEscape(suffix)+"&channel=inapp", "")
	if notificationList.Code != http.StatusOK || !strings.Contains(notificationList.Body.String(), "ORD-PHASE9") {
		t.Fatalf("in-app notification API response = (%d, %s)", notificationList.Code, notificationList.Body.String())
	}
	metricsRecorder := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(metricsRecorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, expected := range []string{
		"events_received_total 1", "events_processed_total 1",
		`notifications_created_total{channel="email"} 1`,
		`notifications_created_total{channel="sms"} 1`,
		`notifications_created_total{channel="inapp"} 1`,
		`notifications_delivered_total{channel="email"} 1`,
		`notifications_delivered_total{channel="sms"} 1`,
	} {
		if !strings.Contains(metricsRecorder.Body.String(), expected) {
			t.Errorf("end-to-end metrics missing %q", expected)
		}
	}
	stopWorkers()
	for range 4 {
		select {
		case workerErr := <-results:
			if workerErr != nil {
				t.Errorf("worker shutdown returned error: %v", workerErr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("worker did not stop after cancellation")
		}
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
