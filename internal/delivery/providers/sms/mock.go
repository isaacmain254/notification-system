package sms

import (
	"context"
	"log/slog"

	"github.com/isaacmain254/notification-system/internal/delivery"
)

type MockProvider struct{ logger *slog.Logger }

func NewMockProvider(logger *slog.Logger) *MockProvider {
	if logger == nil {
		logger = slog.Default()
	}
	return &MockProvider{logger: logger}
}

func (*MockProvider) Name() string { return "mock-sms" }

func (p *MockProvider) Send(ctx context.Context, message delivery.SMSMessage) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	providerID := "mock-" + message.NotificationID
	p.logger.Info("mock SMS accepted", "notification_id", message.NotificationID, "provider_message_id", providerID)
	return providerID, nil
}
