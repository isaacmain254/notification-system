package observability

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics owns one process-local registry. API and worker processes intentionally
// expose separate registries because they run independently.
type Metrics struct {
	registry                *prometheus.Registry
	eventsReceived          prometheus.Counter
	eventsProcessed         prometheus.Counter
	eventsFailed            prometheus.Counter
	notificationsCreated    *prometheus.CounterVec
	notificationsDelivered  *prometheus.CounterVec
	notificationsFailed     *prometheus.CounterVec
	deliveryAttempts        *prometheus.CounterVec
	deliveryDuration        *prometheus.HistogramVec
	eventProcessingDuration prometheus.Histogram
	queueProcessingDuration *prometheus.HistogramVec
	outboxPending           prometheus.Gauge
	workerUp                prometheus.Gauge
}

func NewMetrics(includeWorkerHealth ...bool) *Metrics {
	registry := prometheus.NewRegistry()
	metrics := &Metrics{
		registry: registry,
		eventsReceived: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "events_received_total", Help: "Event ingestion requests accepted by the API, including idempotent replays.",
		}),
		eventsProcessed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "events_processed_total", Help: "Event processing messages completed successfully, including duplicate deliveries.",
		}),
		eventsFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "events_failed_total", Help: "Events permanently rejected during asynchronous processing.",
		}),
		notificationsCreated: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifications_created_total", Help: "Notifications committed by event processing.",
		}, []string{"channel"}),
		notificationsDelivered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifications_delivered_total", Help: "Notifications successfully delivered by a provider.",
		}, []string{"channel"}),
		notificationsFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "notifications_failed_total", Help: "Provider delivery attempts that failed; includes attempts that may be retried.",
		}, []string{"channel"}),
		deliveryAttempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "delivery_attempts_total", Help: "Provider delivery attempts executed by the worker.",
		}, []string{"channel", "outcome"}),
		deliveryDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "delivery_duration_seconds", Help: "Time spent calling notification providers.",
			Buckets: prometheus.DefBuckets,
		}, []string{"channel"}),
		eventProcessingDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "event_processing_duration_seconds", Help: "Time spent processing an event message.",
			Buckets: prometheus.DefBuckets,
		}),
		queueProcessingDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "queue_processing_duration_seconds", Help: "Time spent handling a message from a worker queue.",
			Buckets: prometheus.DefBuckets,
		}, []string{"queue"}),
		outboxPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "outbox_pending_messages", Help: "Current number of unpublished outbox messages.",
		}),
	}
	if len(includeWorkerHealth) > 0 && includeWorkerHealth[0] {
		metrics.workerUp = prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "worker_up", Help: "Whether the worker process has completed startup and is running.",
		})
	}
	registry.MustRegister(
		metrics.eventsReceived, metrics.eventsProcessed, metrics.eventsFailed,
		metrics.notificationsCreated, metrics.notificationsDelivered,
		metrics.notificationsFailed, metrics.deliveryAttempts,
		metrics.deliveryDuration, metrics.eventProcessingDuration,
		metrics.queueProcessingDuration, metrics.outboxPending,
	)
	if metrics.workerUp != nil {
		registry.MustRegister(metrics.workerUp)
	}
	return metrics
}

func (m *Metrics) Handler() http.Handler {
	if m == nil {
		return http.NotFoundHandler()
	}
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) EventReceived() {
	if m != nil {
		m.eventsReceived.Inc()
	}
}

func (m *Metrics) EventProcessed() {
	if m != nil {
		m.eventsProcessed.Inc()
	}
}

func (m *Metrics) EventFailed() {
	if m != nil {
		m.eventsFailed.Inc()
	}
}

func (m *Metrics) NotificationCreated(channel string) {
	if m != nil {
		m.notificationsCreated.WithLabelValues(metricChannel(channel)).Inc()
	}
}

func (m *Metrics) DeliveryResult(channel string, succeeded bool, duration time.Duration) {
	if m == nil {
		return
	}
	channel = metricChannel(channel)
	outcome := "succeeded"
	if succeeded {
		m.notificationsDelivered.WithLabelValues(channel).Inc()
	} else {
		outcome = "failed"
		m.notificationsFailed.WithLabelValues(channel).Inc()
	}
	m.deliveryAttempts.WithLabelValues(channel, outcome).Inc()
	m.deliveryDuration.WithLabelValues(channel).Observe(duration.Seconds())
}

func (m *Metrics) ObserveEventProcessing(duration time.Duration) {
	if m != nil {
		m.eventProcessingDuration.Observe(duration.Seconds())
		m.queueProcessingDuration.WithLabelValues("events").Observe(duration.Seconds())
	}
}

func (m *Metrics) ObserveQueueProcessing(queue string, duration time.Duration) {
	if m != nil {
		m.queueProcessingDuration.WithLabelValues(queue).Observe(duration.Seconds())
	}
}

func (m *Metrics) SetOutboxPending(count int64) {
	if m != nil {
		m.outboxPending.Set(float64(count))
	}
}

func (m *Metrics) SetWorkerUp(up bool) {
	if m == nil || m.workerUp == nil {
		return
	}
	if up {
		m.workerUp.Set(1)
	} else {
		m.workerUp.Set(0)
	}
}

func metricChannel(channel string) string {
	switch channel {
	case "email", "sms", "inapp":
		return channel
	default:
		return "other"
	}
}

// RunMetricsServer serves only the Prometheus endpoint and shuts down when ctx
// is cancelled. Binding is controlled by configuration so operators can keep it
// on a private interface.
func RunMetricsServer(ctx context.Context, address string, metrics *Metrics, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	server := &http.Server{
		Addr: address, Handler: mux, ReadHeaderTimeout: 5 * time.Second,
	}
	result := make(chan error, 1)
	logger.Info("metrics server starting", "addr", address)
	go func() { result <- server.ListenAndServe() }()
	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shut down metrics server: %w", err)
		}
		err := <-result
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("metrics server stopped: %w", err)
		}
		logger.Info("metrics server stopped", "addr", address)
		return nil
	case err := <-result:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("metrics server failed: %w", err)
	}
}
