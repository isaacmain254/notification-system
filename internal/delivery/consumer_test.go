package delivery

import (
	"context"
	"errors"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

type handlerFunc func(context.Context, string, string) error

func (f handlerFunc) Deliver(ctx context.Context, id, channel string) error {
	return f(ctx, id, channel)
}

func TestHandleMessageValidatesAndDispatches(t *testing.T) {
	called := false
	handler := handlerFunc(func(_ context.Context, id, channel string) error {
		called = id == "notification-1" && channel == "email"
		return nil
	})
	err := handleMessage(context.Background(), handler, "email", amqp.Delivery{
		Type: "notification.deliver", Body: []byte(`{"version":1,"notification_id":"notification-1","channel":"email"}`),
	})
	if err != nil || !called {
		t.Fatalf("handleMessage error=%v called=%t", err, called)
	}
	for _, message := range []amqp.Delivery{
		{Type: "other", Body: []byte(`{}`)},
		{Type: "notification.deliver", Body: []byte(`{`)},
		{Type: "notification.deliver", Body: []byte(`{"version":2,"notification_id":"n","channel":"email"}`)},
		{Type: "notification.deliver", Body: []byte(`{"version":1,"notification_id":"n","channel":"sms"}`)},
	} {
		if err := handleMessage(context.Background(), handler, "email", message); err == nil {
			t.Fatal("invalid delivery message accepted")
		}
	}
}

func TestHandleMessagePropagatesRetryableStoreError(t *testing.T) {
	want := errors.New("database unavailable")
	err := handleMessage(context.Background(), handlerFunc(func(context.Context, string, string) error { return want }), "sms", amqp.Delivery{
		Type: "notification.deliver", Body: []byte(`{"version":1,"notification_id":"n","channel":"sms"}`),
	})
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want wrapped database error", err)
	}
}
