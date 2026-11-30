package messaging

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/isaacmain254/notification-system/internal/config"
)

const (
	EventsExchange     = "notifications.events"
	EventQueue         = "notifications.event_processor"
	DeliveryExchange   = "notifications.delivery"
	RetryExchange      = "notifications.retry"
	DeadLetterExchange = "notifications.dead"
	DeadLetterQueue    = "notifications.dead_letter"
)

const (
	initialReconnectDelay = time.Second
	maximumReconnectDelay = 30 * time.Second
)

func connectionString(cfg config.RabbitmqConfig) string {
	u := &url.URL{
		Scheme: "amqp",
		User:   url.UserPassword(cfg.User, cfg.Password),
		Host:   net.JoinHostPort(cfg.Host, fmt.Sprintf("%d", cfg.Port)),
		Path:   "/",
	}
	return u.String()
}

// dial establishes a connection to the RabbitMQ server with a timeout and heartbeat configuration.
func dial(ctx context.Context, cfg config.RabbitmqConfig) (*amqp.Connection, error) {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	return amqp.DialConfig(connectionString(cfg), amqp.Config{
		Dial: func(network, address string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, address)
		},
		Heartbeat: 10 * time.Second,
	})
}

// declareTopology sets up the necessary exchanges, queues, and bindings in RabbitMQ for the notification system.
func declareTopology(ch *amqp.Channel, retrySchedules ...[]time.Duration) error {
	delays := []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute, 5 * time.Minute}
	if len(retrySchedules) > 0 {
		delays = retrySchedules[0]
	}
	if err := ch.ExchangeDeclare(EventsExchange, "topic", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare events exchange: %w", err)
	}
	if _, err := ch.QueueDeclare(EventQueue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare event queue: %w", err)
	}
	if err := ch.QueueBind(EventQueue, "event.#", EventsExchange, false, nil); err != nil {
		return fmt.Errorf("bind event queue: %w", err)
	}
	if err := ch.ExchangeDeclare(DeliveryExchange, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare delivery exchange: %w", err)
	}
	if err := ch.ExchangeDeclare(RetryExchange, "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare retry exchange: %w", err)
	}
	if err := ch.ExchangeDeclare(DeadLetterExchange, "fanout", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare dead-letter exchange: %w", err)
	}
	if _, err := ch.QueueDeclare(DeadLetterQueue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare dead-letter queue: %w", err)
	}
	if err := ch.QueueBind(DeadLetterQueue, "", DeadLetterExchange, false, nil); err != nil {
		return fmt.Errorf("bind dead-letter queue: %w", err)
	}
	for _, name := range []string{"email", "sms", "inapp"} {
		queue := deliveryQueue(name)
		if _, err := ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare %s queue: %w", queue, err)
		}
		if err := ch.QueueBind(queue, name, DeliveryExchange, false, nil); err != nil {
			return fmt.Errorf("bind %s queue: %w", queue, err)
		}
		if name == "inapp" {
			continue
		}
		for index, delay := range delays {
			route := name + "." + strconv.Itoa(index+1)
			retryQueue := retryQueueName(name, index+1, delay)
			args := amqp.Table{
				"x-message-ttl":             int32(delay / time.Millisecond),
				"x-dead-letter-exchange":    DeliveryExchange,
				"x-dead-letter-routing-key": name,
			}
			if _, err := ch.QueueDeclare(retryQueue, true, false, false, false, args); err != nil {
				return fmt.Errorf("declare %s retry queue: %w", name, err)
			}
			if err := ch.QueueBind(retryQueue, route, RetryExchange, false, nil); err != nil {
				return fmt.Errorf("bind %s retry queue: %w", name, err)
			}
		}
	}
	return nil
}

func retryQueueName(channel string, delayIndex int, delay time.Duration) string {
	return fmt.Sprintf("notifications.%s.retry.%d.%dms", channel, delayIndex, delay/time.Millisecond)
}

// reconnectDelay calculates the delay before the next reconnection attempt based on the number of previous attempts, using an exponential backoff strategy.
func reconnectDelay(attempt int) time.Duration {
	delay := initialReconnectDelay
	for i := 1; i < attempt && delay < maximumReconnectDelay; i++ {
		delay *= 2
	}
	if delay > maximumReconnectDelay {
		return maximumReconnectDelay
	}
	return delay
}

// waitReconnect waits for a duration based on the number of reconnection attempts before allowing another connection attempt.
func waitReconnect(ctx context.Context, attempt int) error {
	timer := time.NewTimer(reconnectDelay(attempt))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// DialForWorker exposes the shared RabbitMQ connection setup to sibling worker packages.
func DialForWorker(ctx context.Context, cfg config.RabbitmqConfig) (*amqp.Connection, error) {
	return dial(ctx, cfg)
}

// DeclareTopologyForWorker ensures channel workers use the same durable topology.
func DeclareTopologyForWorker(ch *amqp.Channel, delays ...[]time.Duration) error {
	return declareTopology(ch, delays...)
}

// WaitForReconnect allows sibling workers to share the broker backoff policy.
func WaitForReconnect(ctx context.Context, attempt int) error { return waitReconnect(ctx, attempt) }

// DeadLetter transfers a poison message to the durable dead-letter queue and
// waits for broker confirmation before callers acknowledge the source delivery.
func DeadLetter(ctx context.Context, cfg config.RabbitmqConfig, original amqp.Delivery, reason string) error {
	conn, err := dial(ctx, cfg)
	if err != nil {
		return fmt.Errorf("connect for dead-letter transfer: %w", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("open dead-letter channel: %w", err)
	}
	defer ch.Close()
	if err := declareTopology(ch, cfg.DeliveryRetryDelays); err != nil {
		return err
	}
	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("enable dead-letter confirms: %w", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))
	headers := amqp.Table{}
	for key, value := range original.Headers {
		headers[key] = value
	}
	headers["dead_letter_reason"] = reason
	message := amqp.Publishing{
		ContentType: original.ContentType, DeliveryMode: amqp.Persistent,
		MessageId: original.MessageId, Type: DeadLetterMessageType,
		Timestamp: time.Now().UTC(), Headers: headers, Body: original.Body,
	}
	if err := ch.PublishWithContext(ctx, DeadLetterExchange, "", true, false, message); err != nil {
		return fmt.Errorf("publish dead-letter message: %w", err)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case confirmation, ok := <-confirms:
		if !ok {
			return fmt.Errorf("dead-letter confirm channel closed")
		}
		if !confirmation.Ack {
			return fmt.Errorf("broker negatively acknowledged dead-letter message")
		}
		select {
		case returned := <-returns:
			return fmt.Errorf("dead-letter message unroutable: %s", returned.ReplyText)
		default:
			return nil
		}
	}
}
