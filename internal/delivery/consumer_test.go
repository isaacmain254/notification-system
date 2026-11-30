package delivery

import (
	"context"
	"errors"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

type handlerFunc func(context.Context, string, string, int32, int32) error

func (f handlerFunc) Deliver(ctx context.Context, id, channel string, generation, attempt int32) error {
	return f(ctx, id, channel, generation, attempt)
}

func TestHandleMessageValidatesAndDispatches(t *testing.T) {
	called := false
	handler := handlerFunc(func(_ context.Context, id, channel string, generation, attempt int32) error {
		called = id == "00000000-0000-0000-0000-000000000001" && channel == "email"
		called = called && generation == 0 && attempt == 2
		return nil
	})
	err := handleMessage(context.Background(), handler, "email", amqp.Delivery{
		Type: "notification.deliver", Body: []byte(`{"version":1,"notification_id":"00000000-0000-0000-0000-000000000001","channel":"email","attempt":2}`),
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
	err := handleMessage(context.Background(), handlerFunc(func(context.Context, string, string, int32, int32) error { return want }), "sms", amqp.Delivery{
		Type: "notification.deliver", Body: []byte(`{"version":1,"notification_id":"00000000-0000-0000-0000-000000000001","channel":"sms"}`),
	})
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want wrapped database error", err)
	}
}
