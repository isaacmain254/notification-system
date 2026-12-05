package delivery

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/isaacmain254/notification-system/internal/database/sqlc"
	"github.com/isaacmain254/notification-system/internal/observability"
	"github.com/jackc/pgx/v5/pgtype"
)

type storeStub struct {
	notification                                       Notification
	claimed                                            bool
	claimErr                                           error
	completeErr                                        error
	completeStatus, provider, providerID, errorMessage string
	completed                                          Notification
	completeCalls                                      int
}

func (s *storeStub) ClaimDelivery(_ context.Context, _, _ string, generation, attempt int32, _ float64) (Notification, bool, error) {
	s.notification.RetryGeneration, s.notification.RetryAttempt = generation, attempt
	return s.notification, s.claimed, s.claimErr
}
func (s *storeStub) CompleteDelivery(_ context.Context, notification Notification, status, provider, providerID, message string, _ RetryPolicy) error {
	s.completeCalls++
	s.completeStatus, s.provider, s.providerID, s.errorMessage = status, provider, providerID, message
	s.completed = notification
	return s.completeErr
}
func (s *storeStub) RetryFailedNotification(context.Context, string) error { return nil }

type emailStub struct {
	id  string
	err error
	got EmailMessage
}

func (p *emailStub) Name() string { return "test-email" }
func (p *emailStub) Send(_ context.Context, message EmailMessage) (string, error) {
	p.got = message
	return p.id, p.err
}

type smsStub struct {
	err    error
	called bool
}

func (p *smsStub) Name() string { return "test-sms" }
func (p *smsStub) Send(_ context.Context, _ SMSMessage) (string, error) {
	p.called = true
	return "sms-id", p.err
}

type blockingSMS struct{}

func (blockingSMS) Name() string { return "blocking-sms" }
func (blockingSMS) Send(ctx context.Context, _ SMSMessage) (string, error) {
	<-ctx.Done()
	return "", ctx.Err()
}

func TestDeliveryServiceRecordsSuccessAndSkipsDuplicates(t *testing.T) {
	store := &storeStub{notification: Notification{ID: "n-1", Email: "person@example.test", Subject: "hello", Body: "<b>hi</b>", AttemptNumber: 1}, claimed: true}
	provider := &emailStub{id: "smtp-id"}
	service := NewService(store, provider, nil, time.Second)
	if err := service.Deliver(context.Background(), "n-1", "email", 0, 1); err != nil {
		t.Fatal(err)
	}
	if store.completeStatus != "succeeded" || store.provider != "test-email" || store.providerID != "smtp-id" {
		t.Fatalf("completion = %q %q %q", store.completeStatus, store.provider, store.providerID)
	}
	if provider.got.To != "person@example.test" || provider.got.Subject != "hello" || provider.got.HTML != "<b>hi</b>" {
		t.Fatalf("provider message = %+v", provider.got)
	}
	store.claimed = false
	if err := service.Deliver(context.Background(), "n-1", "email", 0, 1); err != nil {
		t.Fatal(err)
	}
	if store.completeCalls != 1 {
		t.Fatalf("completion calls = %d, want duplicate skipped", store.completeCalls)
	}
}

func TestDeliveryServiceRecordsDeliveryMetrics(t *testing.T) {
	store := &storeStub{notification: Notification{
		ID: "metric-notification", Email: "person@example.test", AttemptNumber: 1,
	}, claimed: true}
	metrics := observability.NewMetrics()
	service := NewServiceWithPolicy(store, &emailStub{id: "smtp-id"}, nil, time.Second, DefaultRetryPolicy(), nil, metrics)
	if err := service.Deliver(context.Background(), "metric-notification", "email", 0, 1); err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, expected := range []string{
		`notifications_delivered_total{channel="email"} 1`,
		`delivery_attempts_total{channel="email",outcome="succeeded"} 1`,
		"delivery_duration_seconds_count{channel=\"email\"} 1",
	} {
		if !strings.Contains(recorder.Body.String(), expected) {
			t.Errorf("metrics output missing %q", expected)
		}
	}
}

func TestDeliveryFailureLogOmitsRecipientAndProviderErrorText(t *testing.T) {
	const phone = "+254700000009"
	const providerError = "rejected recipient " + phone
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	store := &storeStub{notification: Notification{
		ID: "notification-private", Phone: phone, AttemptNumber: 1,
	}, claimed: true}
	service := NewServiceWithPolicy(store, nil, &smsStub{err: errors.New(providerError)},
		time.Second, DefaultRetryPolicy(), logger)
	if err := service.Deliver(context.Background(), "notification-private", "sms", 0, 1); err != nil {
		t.Fatal(err)
	}
	output := logs.String()
	if !strings.Contains(output, "notification-private") || !strings.Contains(output, "provider_error") {
		t.Fatalf("delivery failure log missing safe diagnostic fields: %s", output)
	}
	if strings.Contains(output, phone) || strings.Contains(output, providerError) {
		t.Fatalf("delivery failure log exposed recipient/provider error text: %s", output)
	}
}

func TestDeliveryServicePersistsProviderFailureAndTimeout(t *testing.T) {
	store := &storeStub{notification: Notification{ID: "n-2", Phone: "+254700000000", AttemptNumber: 2}, claimed: true}
	provider := &smsStub{err: errors.New("provider unavailable")}
	service := NewService(store, nil, provider, 30*time.Millisecond)
	if err := service.Deliver(context.Background(), "n-2", "sms", 0, 2); err != nil {
		t.Fatal(err)
	}
	if store.completeStatus != "failed" || store.provider != "test-sms" || !strings.Contains(store.errorMessage, "unavailable") {
		t.Fatalf("failure completion = %+v", store)
	}

	store.claimed, store.completeCalls = true, 0
	store.notification.Phone = ""
	if err := service.Deliver(context.Background(), "n-2", "sms", 0, 2); err != nil {
		t.Fatal(err)
	}
	if store.completeStatus != "failed" || store.provider != "validation" {
		t.Fatalf("missing contact completion = %+v", store)
	}
	store.notification.Phone, store.completeCalls = "+254700000000", 0
	service = NewService(store, nil, blockingSMS{}, 10*time.Millisecond)
	if err := service.Deliver(context.Background(), "n-2", "sms", 0, 2); err != nil {
		t.Fatal(err)
	}
	if store.completeStatus != "failed" || !strings.Contains(store.errorMessage, "deadline") {
		t.Fatalf("timeout completion = %+v", store)
	}
}

type inAppStub struct {
	recipient     sqlc.Recipient
	notifications []sqlc.Notification
	gotID         pgtype.UUID
}

func (s *inAppStub) GetRecipient(context.Context, pgtype.UUID, string) (sqlc.Recipient, error) {
	return s.recipient, nil
}
func (s *inAppStub) ListNotifications(_ context.Context, id pgtype.UUID, _, _ int32) ([]sqlc.Notification, error) {
	s.gotID = id
	return s.notifications, nil
}

func TestInAppServiceScopesListingToResolvedRecipient(t *testing.T) {
	id := pgtype.UUID{Bytes: [16]byte{1}, Valid: true}
	store := &inAppStub{recipient: sqlc.Recipient{ID: id}, notifications: []sqlc.Notification{{Channel: "inapp"}}}
	service := NewInAppService(store)
	got, err := service.List(context.Background(), pgtype.UUID{Bytes: [16]byte{2}, Valid: true}, "external-user", 20, 0)
	if err != nil || len(got) != 1 || store.gotID != id {
		t.Fatalf("List() = %#v, error=%v, recipient=%v", got, err, store.gotID)
	}
	if _, err := service.List(context.Background(), pgtype.UUID{}, "u", 101, 0); err == nil {
		t.Fatal("invalid limit accepted")
	}
}
