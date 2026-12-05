package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/isaacmain254/notification-system/internal/config"
	"github.com/isaacmain254/notification-system/internal/messaging"
	"github.com/isaacmain254/notification-system/internal/observability"
)

type MessageHandler interface {
	Deliver(context.Context, string, string, int32, int32) error
}

var ErrInvalidDeliveryMessage = errors.New("invalid delivery message")

func handleMessage(ctx context.Context, handler MessageHandler, channel string, delivery amqp.Delivery) error {
	if delivery.Type != messaging.DeliveryMessageType {
		return fmt.Errorf("%w: unexpected delivery message type %q", ErrInvalidDeliveryMessage, delivery.Type)
	}
	var message messaging.DeliveryMessage
	if err := json.Unmarshal(delivery.Body, &message); err != nil {
		return fmt.Errorf("%w: decode delivery message: %v", ErrInvalidDeliveryMessage, err)
	}
	if message.Version != 1 || message.NotificationID == "" || message.Channel != channel || message.Generation < 0 || message.Attempt < 0 {
		return fmt.Errorf("%w: unsupported or incomplete %s delivery message", ErrInvalidDeliveryMessage, channel)
	}
	var notificationID pgtype.UUID
	if err := notificationID.Scan(message.NotificationID); err != nil {
		return fmt.Errorf("%w: invalid notification ID", ErrInvalidDeliveryMessage)
	}
	if message.Attempt == 0 {
		message.Attempt = 1
	}
	if err := handler.Deliver(ctx, message.NotificationID, channel, message.Generation, message.Attempt); err != nil {
		return fmt.Errorf("deliver notification %s: %w", message.NotificationID, err)
	}
	return nil
}

// RunConsumer consumes one durable channel queue and reconnects after broker failures.
func RunConsumer(ctx context.Context, cfg config.RabbitmqConfig, channel string, handler MessageHandler, prefetch int, logger *slog.Logger, instrumentation ...*observability.Metrics) error {
	if channel != "email" && channel != "sms" {
		return fmt.Errorf("unsupported delivery consumer channel %q", channel)
	}
	if logger == nil {
		logger = slog.Default()
	}
	var metrics *observability.Metrics
	if len(instrumentation) > 0 {
		metrics = instrumentation[0]
	}
	if prefetch < 1 {
		prefetch = 1
	}
	attempt := 0
	for ctx.Err() == nil {
		conn, err := messaging.DialForWorker(ctx, cfg)
		if err != nil {
			attempt++
			logger.Warn("connect to RabbitMQ delivery consumer", "channel", channel, "error", err)
			if messaging.WaitForReconnect(ctx, attempt) != nil {
				return nil
			}
			continue
		}
		ch, err := conn.Channel()
		if err == nil {
			err = messaging.DeclareTopologyForWorker(ch, cfg.DeliveryRetryDelays)
		}
		if err == nil {
			err = ch.Qos(prefetch, 0, false)
		}
		var deliveries <-chan amqp.Delivery
		if err == nil {
			deliveries, err = ch.Consume("notifications."+channel, "", false, false, false, false, nil)
		}
		if err != nil {
			attempt++
			if ch != nil {
				_ = ch.Close()
			}
			_ = conn.Close()
			logger.Warn("initialize RabbitMQ delivery consumer", "channel", channel, "error", err)
			if messaging.WaitForReconnect(ctx, attempt) != nil {
				return nil
			}
			continue
		}
		attempt = 0
		connClosed := conn.NotifyClose(make(chan *amqp.Error, 1))
		chClosed := ch.NotifyClose(make(chan *amqp.Error, 1))
		connected := true
		for connected && ctx.Err() == nil {
			select {
			case <-ctx.Done():
				connected = false
			case <-connClosed:
				connected = false
			case <-chClosed:
				connected = false
			case msg, ok := <-deliveries:
				if !ok {
					connected = false
					continue
				}
				started := time.Now()
				handleErr := handleMessage(ctx, handler, channel, msg)
				if metrics != nil {
					metrics.ObserveQueueProcessing(channel, time.Since(started))
				}
				if err := handleErr; err != nil {
					logger.Error("deliver notification", "channel", channel, "message_id", msg.MessageId, "error", err)
					if errors.Is(err, ErrInvalidDeliveryMessage) {
						if deadErr := messaging.DeadLetter(ctx, cfg, msg, err.Error()); deadErr != nil {
							logger.Error("dead-letter invalid delivery message", "channel", channel, "message_id", msg.MessageId, "error", deadErr)
							if nackErr := msg.Nack(false, true); nackErr != nil {
								connected = false
							}
							continue
						}
						if ackErr := msg.Ack(false); ackErr != nil {
							connected = false
						}
						continue
					}
					timer := time.NewTimer(time.Second)
					select {
					case <-ctx.Done():
						timer.Stop()
						connected = false
					case <-timer.C:
					}
					if !connected {
						continue
					}
					if nackErr := msg.Nack(false, true); nackErr != nil {
						logger.Error("requeue delivery message", "error", nackErr)
						connected = false
					}
					continue
				}
				if err := msg.Ack(false); err != nil {
					logger.Error("acknowledge delivery message", "error", err)
					connected = false
				}
			}
		}
		_ = ch.Close()
		_ = conn.Close()
	}
	return nil
}
