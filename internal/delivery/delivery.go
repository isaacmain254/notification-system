package delivery

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/isaacmain254/notification-system/internal/database/sqlc"
	"github.com/isaacmain254/notification-system/internal/observability"
	"github.com/jackc/pgx/v5/pgtype"
)

type EmailMessage struct {
	NotificationID string
	To             string
	Subject        string
	HTML           string
}

type SMSMessage struct {
	NotificationID string
	To             string
	Body           string
}

type EmailProvider interface {
	Name() string
	Send(context.Context, EmailMessage) (providerMessageID string, err error)
}

type SMSProvider interface {
	Name() string
	Send(context.Context, SMSMessage) (providerMessageID string, err error)
}

type Notification struct {
	ID              string
	Channel         string
	RecipientID     string
	RetryGeneration int32
	RetryAttempt    int32
	AttemptNumber   int32
	Email           string
	Phone           string
	Subject         string
	Body            string
}

type Store interface {
	ClaimDelivery(context.Context, string, string, int32, int32, float64) (Notification, bool, error)
	CompleteDelivery(context.Context, Notification, string, string, string, string, RetryPolicy) error
	RetryFailedNotification(context.Context, string) error
}

type RetryPolicy struct {
	MaxAttempts int
	Delays      []time.Duration
}

func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{MaxAttempts: 5, Delays: []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute, 5 * time.Minute}}
}

var ErrDeliveryInProgress = errors.New("notification delivery is already in progress")
var ErrNotificationNotRetryable = errors.New("notification is not eligible for manual retry")

type Service struct {
	store       Store
	email       EmailProvider
	sms         SMSProvider
	timeout     time.Duration
	logger      *slog.Logger
	retryPolicy RetryPolicy
	metrics     *observability.Metrics
}

func NewService(store Store, email EmailProvider, sms SMSProvider, timeout time.Duration, loggers ...*slog.Logger) *Service {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	logger := slog.Default()
	if len(loggers) > 0 && loggers[0] != nil {
		logger = loggers[0]
	}
	return newService(store, email, sms, timeout, DefaultRetryPolicy(), logger)
}

func NewServiceWithPolicy(store Store, email EmailProvider, sms SMSProvider, timeout time.Duration, policy RetryPolicy, logger *slog.Logger, metrics ...*observability.Metrics) *Service {
	if logger == nil {
		logger = slog.Default()
	}
	service := newService(store, email, sms, timeout, policy, logger)
	if len(metrics) > 0 {
		service.metrics = metrics[0]
	}
	return service
}

func newService(store Store, email EmailProvider, sms SMSProvider, timeout time.Duration, policy RetryPolicy, logger *slog.Logger) *Service {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	if policy.MaxAttempts < 1 || len(policy.Delays) != policy.MaxAttempts-1 {
		policy = DefaultRetryPolicy()
	}
	return &Service{store: store, email: email, sms: sms, timeout: timeout, logger: logger, retryPolicy: policy}
}

// Deliver claims the notification before calling an external provider. Provider
// failures are persisted as failed attempts; database failures are returned so
// the RabbitMQ delivery can be requeued.
func (s *Service) Deliver(ctx context.Context, notificationID, channel string, generation, retryAttempt int32) error {
	if retryAttempt < 1 {
		retryAttempt = 1
	}
	notification, claimed, err := s.store.ClaimDelivery(ctx, notificationID, channel, generation, retryAttempt, s.timeout.Seconds()+30)
	if err != nil {
		return fmt.Errorf("claim %s delivery: %w", channel, err)
	}
	if !claimed {
		return nil
	}

	providerCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	providerStarted := time.Now()
	var provider, providerMessageID string
	var sendErr error
	switch channel {
	case "email":
		if notification.Email == "" {
			provider, sendErr = "validation", fmt.Errorf("recipient has no email address")
			break
		}
		if s.email == nil {
			provider, sendErr = "unconfigured", fmt.Errorf("email provider is not configured")
			break
		}
		provider = s.email.Name()
		providerMessageID, sendErr = s.email.Send(providerCtx, EmailMessage{
			NotificationID: notification.ID, To: notification.Email,
			Subject: notification.Subject, HTML: notification.Body,
		})
	case "sms":
		if notification.Phone == "" {
			provider, sendErr = "validation", fmt.Errorf("recipient has no phone number")
			break
		}
		if s.sms == nil {
			provider, sendErr = "unconfigured", fmt.Errorf("SMS provider is not configured")
			break
		}
		provider = s.sms.Name()
		providerMessageID, sendErr = s.sms.Send(providerCtx, SMSMessage{
			NotificationID: notification.ID, To: notification.Phone, Body: notification.Body,
		})
	default:
		return fmt.Errorf("unsupported delivery channel %q", channel)
	}
	if s.metrics != nil {
		s.metrics.DeliveryResult(channel, sendErr == nil, time.Since(providerStarted))
	}
	status, errorMessage := "succeeded", ""
	if sendErr != nil {
		status, errorMessage = "failed", sendErr.Error()
	}
	if err := s.store.CompleteDelivery(ctx, notification, status, provider, providerMessageID, errorMessage, s.retryPolicy); err != nil {
		return fmt.Errorf("record %s delivery result: %w", channel, err)
	}
	if sendErr != nil {
		s.logger.Error("notification delivery failed",
			"notification_id", notification.ID,
			"channel", channel,
			"provider", provider,
			"attempt", notification.RetryAttempt,
			"failure_kind", deliveryFailureKind(sendErr),
			"error_type", fmt.Sprintf("%T", sendErr),
		)
	} else {
		s.logger.Info("notification delivered", "notification_id", notification.ID, "channel", channel, "provider", provider, "attempt", notification.RetryAttempt, "provider_message_id", providerMessageID)
	}
	return nil
}

func deliveryFailureKind(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "provider_error"
	}
}

// RetryFailed starts a fresh retry generation and leaves historical attempts intact.
func (s *Service) RetryFailed(ctx context.Context, notificationID string) error {
	return s.store.RetryFailedNotification(ctx, notificationID)
}

type InAppStore interface {
	GetRecipient(context.Context, pgtype.UUID, string) (sqlc.Recipient, error)
	ListNotifications(context.Context, pgtype.UUID, int32, int32) ([]sqlc.Notification, error)
}

type InAppService struct{ store InAppStore }

func NewInAppService(store InAppStore) *InAppService { return &InAppService{store: store} }

func (s *InAppService) List(ctx context.Context, applicationID pgtype.UUID, externalUserID string, limit, offset int32) ([]sqlc.Notification, error) {
	if limit < 1 || limit > 100 {
		return nil, fmt.Errorf("limit must be between 1 and 100")
	}
	if offset < 0 {
		return nil, fmt.Errorf("offset must not be negative")
	}
	recipient, err := s.store.GetRecipient(ctx, applicationID, externalUserID)
	if err != nil {
		return nil, fmt.Errorf("find notification recipient: %w", err)
	}
	return s.store.ListNotifications(ctx, recipient.ID, limit, offset)
}
