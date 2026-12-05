package http

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/isaacmain254/notification-system/internal/database"
	"github.com/isaacmain254/notification-system/internal/database/sqlc"
)

type managementStub struct {
	ManagementAPI
	readyErr       error
	event          sqlc.Event
	eventAppID     pgtype.UUID
	template       sqlc.Template
	createErr      error
	recipient      sqlc.Recipient
	listed         []sqlc.Notification
	total          int64
	gotAppID       pgtype.UUID
	gotRecipientID pgtype.UUID
	gotChannel     string
	gotStatus      string
	gotLimit       int32
	gotOffset      int32
	retried        sqlc.Notification
	retryErr       error
}

func (s *managementStub) Ready(context.Context) error { return s.readyErr }

func (s *managementStub) GetEventForApplication(_ context.Context, appID pgtype.UUID, _ string) (sqlc.Event, error) {
	s.eventAppID = appID
	return s.event, nil
}

func (s *managementStub) CreateManagedTemplate(_ context.Context, appID pgtype.UUID, eventType, channel string, subject pgtype.Text, body string) (sqlc.Template, error) {
	s.gotAppID = appID
	if s.createErr != nil {
		return sqlc.Template{}, s.createErr
	}
	s.template.ApplicationID = appID
	s.template.EventType = eventType
	s.template.Channel = channel
	s.template.Subject = subject
	s.template.Body = body
	return s.template, nil
}

func (s *managementStub) ResolveManagedRecipient(_ context.Context, appID pgtype.UUID, _ string) (sqlc.Recipient, error) {
	s.gotAppID = appID
	return s.recipient, nil
}

func (s *managementStub) ListManagedNotifications(_ context.Context, appID, recipientID pgtype.UUID, channel, status string, limit, offset int32) ([]sqlc.Notification, int64, error) {
	s.gotAppID, s.gotRecipientID = appID, recipientID
	s.gotChannel, s.gotStatus = channel, status
	s.gotLimit, s.gotOffset = limit, offset
	return s.listed, s.total, nil
}

func (s *managementStub) RetryManagedNotification(context.Context, pgtype.UUID, pgtype.UUID, string) (sqlc.Notification, error) {
	return s.retried, s.retryErr
}

func managementTestRouter(store *managementStub) http.Handler {
	appID := pgtype.UUID{Bytes: [16]byte{1}, Valid: true}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return NewRouter(testApplicationLookup{id: appID}, nil, logger, store)
}

func managementRequest(router http.Handler, method, path, body string, authenticated bool) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if authenticated {
		req.Header.Set("X-API-Key", testAPIKey)
	}
	res := httptest.NewRecorder()
	router.ServeHTTP(res, req)
	return res
}

func TestReadyChecksDatabase(t *testing.T) {
	store := &managementStub{}
	router := managementTestRouter(store)
	if got := managementRequest(router, http.MethodGet, "/ready", "", false); got.Code != http.StatusOK {
		t.Fatalf("ready status = %d, want %d", got.Code, http.StatusOK)
	}
	store.readyErr = errors.New("database offline")
	if got := managementRequest(router, http.MethodGet, "/ready", "", false); got.Code != http.StatusServiceUnavailable {
		t.Fatalf("unready status = %d, want %d", got.Code, http.StatusServiceUnavailable)
	}
}

func TestManagedEventLookupRequiresAuthenticationAndUsesApplicationScope(t *testing.T) {
	store := &managementStub{event: sqlc.Event{
		ID: pgtype.UUID{Bytes: [16]byte{9}, Valid: true}, EventType: "order.created",
		Status: "processed", Payload: []byte(`{"order_id":"ORD-1"}`),
		CreatedAt: pgtype.Timestamptz{Time: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Valid: true},
	}}
	router := managementTestRouter(store)
	if got := managementRequest(router, http.MethodGet, "/api/v1/events/00000000-0000-0000-0000-000000000009", "", false); got.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want %d", got.Code, http.StatusUnauthorized)
	}
	got := managementRequest(router, http.MethodGet, "/api/v1/events/00000000-0000-0000-0000-000000000009", "", true)
	if got.Code != http.StatusOK || !strings.Contains(got.Body.String(), `"status":"processed"`) {
		t.Fatalf("event lookup = (%d, %s)", got.Code, got.Body.String())
	}
	if store.eventAppID.Bytes != [16]byte{1} {
		t.Fatalf("event lookup application scope = %v", store.eventAppID)
	}
}

func TestCreateTemplateValidatesInputAndMapsDuplicateConflict(t *testing.T) {
	store := &managementStub{template: sqlc.Template{
		ID:        pgtype.UUID{Bytes: [16]byte{3}, Valid: true},
		IsActive:  true,
		CreatedAt: pgtype.Timestamptz{Time: time.Now(), Valid: true},
		UpdatedAt: pgtype.Timestamptz{Time: time.Now(), Valid: true},
	}}
	router := managementTestRouter(store)
	invalid := managementRequest(router, http.MethodPost, "/api/v1/templates",
		`{"event_type":"Bad Event","channel":"email","body":"hello"}`, true)
	if invalid.Code != http.StatusUnprocessableEntity {
		t.Fatalf("invalid template status = %d, want %d; body=%s", invalid.Code, http.StatusUnprocessableEntity, invalid.Body.String())
	}
	valid := managementRequest(router, http.MethodPost, "/api/v1/templates",
		`{"event_type":"order.created","channel":"email","subject":"Order","body":"Hello {{.Data.order_id}}"}`, true)
	if valid.Code != http.StatusCreated || !strings.Contains(valid.Body.String(), `"is_active":true`) {
		t.Fatalf("valid template response = (%d, %s)", valid.Code, valid.Body.String())
	}
	store.createErr = &pgconn.PgError{Code: "23505"}
	duplicate := managementRequest(router, http.MethodPost, "/api/v1/templates",
		`{"event_type":"order.created","channel":"email","body":"Hello"}`, true)
	if duplicate.Code != http.StatusConflict {
		t.Fatalf("duplicate template status = %d, want %d", duplicate.Code, http.StatusConflict)
	}
}

func TestNotificationListRequiresRecipientAndPassesFilters(t *testing.T) {
	store := &managementStub{
		recipient: sqlc.Recipient{ID: pgtype.UUID{Bytes: [16]byte{4}, Valid: true}},
		listed:    []sqlc.Notification{{ID: pgtype.UUID{Bytes: [16]byte{5}, Valid: true}, Status: "pending", Channel: "inapp"}},
		total:     7,
	}
	router := managementTestRouter(store)
	missing := managementRequest(router, http.MethodGet, "/api/v1/notifications?limit=5", "", true)
	if missing.Code != http.StatusBadRequest {
		t.Fatalf("missing recipient status = %d, want %d", missing.Code, http.StatusBadRequest)
	}
	got := managementRequest(router, http.MethodGet,
		"/api/v1/notifications?external_user_id=user-1&limit=5&offset=10&channel=inapp&status=pending", "", true)
	if got.Code != http.StatusOK || !strings.Contains(got.Body.String(), `"total":7`) {
		t.Fatalf("notification list = (%d, %s)", got.Code, got.Body.String())
	}
	if store.gotAppID.Bytes != [16]byte{1} || store.gotRecipientID.Bytes != [16]byte{4} ||
		store.gotChannel != "inapp" || store.gotStatus != "pending" || store.gotLimit != 5 || store.gotOffset != 10 {
		t.Fatalf("notification list filters/scope = %#v", store)
	}
}

func TestManualRetryRejectsIneligibleNotification(t *testing.T) {
	store := &managementStub{
		recipient: sqlc.Recipient{ID: pgtype.UUID{Bytes: [16]byte{4}, Valid: true}},
		retryErr:  database.ErrManagedNotificationNotRetryable,
	}
	router := managementTestRouter(store)
	got := managementRequest(router, http.MethodPost,
		"/api/v1/notifications/00000000-0000-0000-0000-000000000009/retry?external_user_id=user-1", "", true)
	if got.Code != http.StatusConflict {
		t.Fatalf("retry status = %d, want %d; body=%s", got.Code, http.StatusConflict, got.Body.String())
	}
}

func TestManagementRejectsInvalidPagination(t *testing.T) {
	store := &managementStub{}
	router := managementTestRouter(store)
	got := managementRequest(router, http.MethodGet,
		"/api/v1/notifications?external_user_id=user-1&limit=101", "", true)
	if got.Code != http.StatusBadRequest {
		t.Fatalf("pagination status = %d, want %d", got.Code, http.StatusBadRequest)
	}
}
