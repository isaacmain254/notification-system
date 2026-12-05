//go:build integration

package messaging

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/isaacmain254/notification-system/internal/database/sqlc"
	testintegration "github.com/isaacmain254/notification-system/internal/testsupport/integration"
)

func TestMain(m *testing.M) {
	var stop func(context.Context) error
	if os.Getenv("TEST_RABBITMQ_URL") == "" {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		endpoint, terminate, err := testintegration.StartRabbitMQ(ctx)
		cancel()
		if err != nil {
			fmt.Fprintln(os.Stderr, "start RabbitMQ integration container:", err)
			os.Exit(1)
		}
		stop = terminate
		if err := os.Setenv("TEST_RABBITMQ_URL", endpoint); err != nil {
			fmt.Fprintln(os.Stderr, "set TEST_RABBITMQ_URL:", err)
			os.Exit(1)
		}
	}
	code := m.Run()
	if stop != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		if err := stop(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "stop RabbitMQ integration container:", err)
		}
		cancel()
	}
	os.Exit(code)
}

func TestRabbitMQConfirmedPublishAndUnroutableDetection(t *testing.T) {
	uri := os.Getenv("TEST_RABBITMQ_URL")
	if uri == "" {
		t.Skip("set TEST_RABBITMQ_URL to a dedicated RabbitMQ instance")
	}
	conn, err := amqp.Dial(uri)
	if err != nil {
		t.Fatalf("connect to RabbitMQ: %v", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	if err := declareTopology(ch); err != nil {
		t.Fatal(err)
	}
	publisher, err := newConfirmedPublisher(ch)
	if err != nil {
		t.Fatal(err)
	}
	deliveries, err := ch.Consume(EventQueue, "phase4-test", false, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	message := sqlc.OutboxMessage{
		ID:          pgtype.UUID{Bytes: [16]byte{0x71}, Valid: true},
		MessageType: EventReceivedType, RoutingKey: fmt.Sprintf("event.integration.%d", time.Now().UnixNano()),
		Payload: []byte(`{"version":1,"event_id":"integration"}`),
	}
	if err := publisher.publish(ctx, ch, message); err != nil {
		t.Fatalf("confirmed publish: %v", err)
	}
	select {
	case delivery := <-deliveries:
		if delivery.MessageId != uuidText(message.ID) || delivery.DeliveryMode != amqp.Persistent {
			t.Fatalf("received message metadata: ID=%q mode=%d", delivery.MessageId, delivery.DeliveryMode)
		}
		if err := delivery.Nack(false, true); err != nil {
			t.Fatalf("requeue received message: %v", err)
		}
		select {
		case redelivery := <-deliveries:
			if !redelivery.Redelivered {
				t.Fatal("requeued message was not marked as redelivered")
			}
			if err := redelivery.Ack(false); err != nil {
				t.Fatalf("ack redelivered message: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("requeued event was not redelivered before timeout")
		}
	case <-ctx.Done():
		t.Fatal("published event was not consumed before timeout")
	}

	unroutable := message
	unroutable.RoutingKey = "unroutable." + strings.TrimPrefix(message.RoutingKey, "event.")
	if err := publisher.publish(ctx, ch, unroutable); err == nil || !strings.Contains(err.Error(), "unroutable") {
		t.Fatalf("unroutable publish error = %v, want unroutable error", err)
	}
}

func TestRabbitMQRetryTTLAndDeadLetterRouting(t *testing.T) {
	uri := os.Getenv("TEST_RABBITMQ_URL")
	if uri == "" {
		t.Skip("set TEST_RABBITMQ_URL to a dedicated RabbitMQ instance")
	}
	conn, err := amqp.Dial(uri)
	if err != nil {
		t.Fatalf("connect to RabbitMQ: %v", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	suffix := fmt.Sprintf("phase7.%d", time.Now().UnixNano())
	deliveryExchange, retryExchange, deadExchange := suffix+".delivery", suffix+".retry", suffix+".dead"
	primaryQueue, retryQueue, deadQueue := suffix+".primary", suffix+".retry.1", suffix+".dead"
	for _, exchange := range []struct{ name, kind string }{{deliveryExchange, "direct"}, {retryExchange, "direct"}, {deadExchange, "direct"}} {
		if err := ch.ExchangeDeclare(exchange.name, exchange.kind, false, true, false, false, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ch.QueueDeclare(primaryQueue, false, false, true, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(primaryQueue, "email", deliveryExchange, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDeclare(deadQueue, false, false, true, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(deadQueue, "dead", deadExchange, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDeclare(retryQueue, false, false, true, false, amqp.Table{
		"x-message-ttl": int32(50), "x-dead-letter-exchange": deliveryExchange, "x-dead-letter-routing-key": "email",
	}); err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(retryQueue, "email.retry", retryExchange, false, nil); err != nil {
		t.Fatal(err)
	}
	primary, err := ch.Consume(primaryQueue, "", false, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	dead, err := ch.Consume(deadQueue, "", false, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	body := []byte(`{"version":1,"notification_id":"phase7-retry","channel":"email"}`)
	if err := ch.PublishWithContext(ctx, retryExchange, "email.retry", false, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, Type: DeliveryMessageType, Body: body,
	}); err != nil {
		t.Fatalf("publish delayed retry: %v", err)
	}
	select {
	case message := <-primary:
		if string(message.Body) != string(body) || message.Type != DeliveryMessageType || message.DeliveryMode != amqp.Persistent {
			t.Fatalf("retried message = type %q mode %d body %s", message.Type, message.DeliveryMode, message.Body)
		}
		if err := message.Ack(false); err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("retry did not expire and route back to delivery exchange")
	}
	if err := ch.PublishWithContext(ctx, deadExchange, "dead", false, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, Type: DeadLetterMessageType, Body: body,
	}); err != nil {
		t.Fatalf("publish dead-letter message: %v", err)
	}
	select {
	case message := <-dead:
		if string(message.Body) != string(body) || message.Type != DeadLetterMessageType || message.DeliveryMode != amqp.Persistent {
			t.Fatalf("dead-letter queue message = %#v", message)
		}
		if err := message.Ack(false); err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("dead-letter exchange did not route to its queue")
	}
}
