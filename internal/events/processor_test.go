package events

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/isaacmain254/notification-system/internal/observability"
)

type processorStore struct {
	processErr error
	failed     bool
}

func (s *processorStore) ProcessEvent(_ context.Context, _ string, render func(ProcessData) ([]RenderedNotification, error)) error {
	if s.processErr != nil {
		return s.processErr
	}
	_, err := render(ProcessData{Payload: []byte(`{"order_id":"A-17","name":"<Ada>"}`),
		Email: "ada@example.test", Phone: "+254700000000", Templates: []ProcessTemplate{
			{Channel: "email", Subject: "Order {{.Data.order_id}}", Body: "<b>{{.Data.name}}</b> {{.Recipient.email}}"},
			{Channel: "sms", Body: "Hi {{.Recipient.external_user_id}}"},
			{Channel: "inapp", Body: "Order {{.Data.order_id}}"},
		}})
	return err
}
func (s *processorStore) MarkEventFailed(context.Context, string) error { s.failed = true; return nil }

func TestRenderNotificationsUsesSafeChannelTemplates(t *testing.T) {
	got, err := renderNotifications(ProcessData{Payload: []byte(`{"order_id":"A-17","name":"<Ada>"}`),
		ExternalUserID: "user-1", Email: "ada@example.test", Phone: "+254700000000", Templates: []ProcessTemplate{
			{Channel: "email", Subject: "Order {{.Data.order_id}}", Body: "<b>{{.Data.name}}</b> {{.Recipient.email}}"},
			{Channel: "sms", Body: "Hi {{.Recipient.external_user_id}}"},
			{Channel: "inapp", Body: "Order {{.Data.order_id}}"},
		}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("rendered notifications = %d, want 3", len(got))
	}
	if got[0].Subject != "Order A-17" || !strings.Contains(got[0].Body, "&lt;Ada&gt;") {
		t.Fatalf("email rendering = %#v", got[0])
	}
	if got[1].Body != "Hi user-1" || got[2].Body != "Order A-17" {
		t.Fatalf("text rendering = %#v", got[1:])
	}
}

func TestRenderNotificationsSkipsChannelsWithoutContact(t *testing.T) {
	got, err := renderNotifications(ProcessData{Payload: []byte(`{}`), Templates: []ProcessTemplate{
		{Channel: "email", Body: "{{.Recipient.email}}"},
		{Channel: "sms", Body: "{{.Recipient.phone}}"},
		{Channel: "inapp", Body: "Hello"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Channel != "inapp" {
		t.Fatalf("notifications = %#v, want only in-app", got)
	}
}

func TestRenderNotificationsRejectsMalformedTemplatePermanently(t *testing.T) {
	_, err := renderNotifications(ProcessData{Payload: []byte(`{}`), Templates: []ProcessTemplate{{Channel: "inapp", Body: "{{.missing}}"}}})
	if !errors.Is(err, ErrPermanentProcessing) {
		t.Fatalf("render error = %v, want permanent processing error", err)
	}
}

func TestEventProcessorMarksPermanentFailuresAndRetriesTransientErrors(t *testing.T) {
	permanent := &processorStore{processErr: ErrPermanentProcessing}
	if err := NewEventProcessor(permanent).Process(context.Background(), "id"); err != nil || !permanent.failed {
		t.Fatalf("permanent processing: error=%v failed=%t", err, permanent.failed)
	}
	transient := &processorStore{processErr: errors.New("database unavailable")}
	if err := NewEventProcessor(transient).Process(context.Background(), "id"); err == nil || transient.failed {
		t.Fatalf("transient processing: error=%v failed=%t, want retryable error", err, transient.failed)
	}
}

func TestEventProcessorRecordsSuccessAndCreationMetrics(t *testing.T) {
	metrics := observability.NewMetrics()
	if err := NewEventProcessor(&processorStore{}, metrics).Process(context.Background(), "event-1"); err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, expected := range []string{
		"events_processed_total 1",
		`notifications_created_total{channel="email"} 1`,
		`notifications_created_total{channel="inapp"} 1`,
		`notifications_created_total{channel="sms"} 1`,
	} {
		if !strings.Contains(recorder.Body.String(), expected) {
			t.Errorf("metrics output missing %q", expected)
		}
	}
}
