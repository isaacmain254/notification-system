package sms

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/isaacmain254/notification-system/internal/delivery"
)

func TestMockProviderAcceptsSMSWithoutLoggingRecipient(t *testing.T) {
	var logs bytes.Buffer
	provider := NewMockProvider(slog.New(slog.NewJSONHandler(&logs, nil)))
	id, err := provider.Send(context.Background(), delivery.SMSMessage{NotificationID: "n-1", To: "+254700000000", Body: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	if id != "mock-n-1" {
		t.Fatalf("provider message ID = %q", id)
	}
	if strings.Contains(logs.String(), "+254700000000") || !strings.Contains(logs.String(), "n-1") {
		t.Fatalf("SMS log content = %q", logs.String())
	}
}
