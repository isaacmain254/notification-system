package observability

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsExposeExpectedCountersHistogramsAndGauge(t *testing.T) {
	metrics := NewMetrics(true)
	metrics.EventReceived()
	metrics.EventProcessed()
	metrics.EventFailed()
	metrics.NotificationCreated("email")
	metrics.DeliveryResult("email", true, 250*time.Millisecond)
	metrics.DeliveryResult("sms", false, time.Second)
	metrics.ObserveEventProcessing(10 * time.Millisecond)
	metrics.ObserveQueueProcessing("email", 20*time.Millisecond)
	metrics.SetOutboxPending(3)
	metrics.SetWorkerUp(true)

	recorder := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := recorder.Body.String()
	for _, expected := range []string{
		"events_received_total 1",
		"events_processed_total 1",
		"events_failed_total 1",
		`notifications_created_total{channel="email"} 1`,
		`notifications_delivered_total{channel="email"} 1`,
		`notifications_failed_total{channel="sms"} 1`,
		`delivery_attempts_total{channel="email",outcome="succeeded"} 1`,
		`delivery_attempts_total{channel="sms",outcome="failed"} 1`,
		"delivery_duration_seconds_count{channel=\"email\"} 1",
		"event_processing_duration_seconds_count 1",
		`queue_processing_duration_seconds_count{queue="email"} 1`,
		"outbox_pending_messages 3",
		"worker_up 1",
	} {
		if !strings.Contains(body, expected) {
			t.Errorf("metrics output missing %q", expected)
		}
	}
}

func TestMetricsServerStopsWhenContextIsCancelled(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- RunMetricsServer(ctx, address, NewMetrics(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()
	deadline := time.After(2 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var response *http.Response
	for response == nil {
		got, err := http.Get("http://" + address + "/metrics")
		if err == nil {
			response = got
			break
		}
		select {
		case <-deadline:
			cancel()
			t.Fatalf("metrics endpoint did not start: %v", err)
		case <-ticker.C:
		}
	}
	body, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil || response.StatusCode != http.StatusOK || !strings.Contains(string(body), "events_received_total") {
		cancel()
		t.Fatalf("metrics endpoint response status=%d error=%v body=%s", response.StatusCode, err, body)
	}
	cancel()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("metrics server shutdown error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("metrics server did not stop after cancellation")
	}
}
