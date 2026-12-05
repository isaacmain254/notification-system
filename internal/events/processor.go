package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"log/slog"
	"strings"
	texttemplate "text/template"
	"time"

	"github.com/isaacmain254/notification-system/internal/observability"
)

var ErrPermanentProcessing = errors.New("permanent event processing error")

type ProcessTemplate struct {
	Channel string
	Subject string
	Body    string
}

type ProcessData struct {
	EventID        string
	ApplicationID  string
	EventType      string
	Payload        []byte
	RecipientID    string
	ExternalUserID string
	Email          string
	Phone          string
	Templates      []ProcessTemplate
}

type RenderedNotification struct {
	Channel string
	Subject string
	Body    string
}

type EventProcessingStore interface {
	ProcessEvent(context.Context, string, func(ProcessData) ([]RenderedNotification, error)) error
	MarkEventFailed(context.Context, string) error
}

type EventProcessor struct {
	store   EventProcessingStore
	metrics *observability.Metrics
	logger  *slog.Logger
}

func NewEventProcessor(store EventProcessingStore, metrics ...*observability.Metrics) *EventProcessor {
	return NewEventProcessorWithLogger(store, slog.Default(), metrics...)
}

func NewEventProcessorWithLogger(store EventProcessingStore, logger *slog.Logger, metrics ...*observability.Metrics) *EventProcessor {
	var instrumentation *observability.Metrics
	if len(metrics) > 0 {
		instrumentation = metrics[0]
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &EventProcessor{store: store, metrics: instrumentation, logger: logger}
}

// Process completes database work before returning, making the broker ack a durable handoff.
func (p *EventProcessor) Process(ctx context.Context, eventID string) error {
	started := time.Now()
	created := make(map[string]int)
	err := p.store.ProcessEvent(ctx, eventID, func(input ProcessData) ([]RenderedNotification, error) {
		rendered, err := renderNotifications(input)
		if err == nil {
			for _, notification := range rendered {
				created[notification.Channel]++
			}
		}
		return rendered, err
	})
	if err == nil || !errors.Is(err, ErrPermanentProcessing) {
		if p.metrics != nil {
			p.metrics.ObserveEventProcessing(time.Since(started))
		}
		if err == nil {
			if p.metrics != nil {
				p.metrics.EventProcessed()
				for channel, count := range created {
					for range count {
						p.metrics.NotificationCreated(channel)
					}
				}
			}
		} else {
			p.logger.Error("event processing failed", "event_id", eventID, "failure_kind", "transient_processing")
		}
		return err
	}
	if markErr := p.store.MarkEventFailed(ctx, eventID); markErr != nil {
		p.logger.Error("mark permanent event failure", "event_id", eventID, "failure_kind", "database")
		return fmt.Errorf("mark permanently invalid event failed: %w (processing error: %v)", markErr, err)
	}
	p.logger.Warn("event marked failed", "event_id", eventID, "failure_kind", "permanent_processing")
	if p.metrics != nil {
		p.metrics.EventFailed()
		p.metrics.ObserveEventProcessing(time.Since(started))
	}
	return nil
}

type templateContext struct {
	Data      map[string]any    `json:"-"`
	Recipient map[string]string `json:"recipient"`
}

func renderNotifications(input ProcessData) ([]RenderedNotification, error) {
	var data map[string]any
	if err := json.Unmarshal(input.Payload, &data); err != nil || data == nil {
		return nil, fmt.Errorf("%w: event payload is not a JSON object", ErrPermanentProcessing)
	}
	ctx := templateContext{Data: data, Recipient: map[string]string{
		"external_user_id": input.ExternalUserID, "email": input.Email, "phone": input.Phone,
	}}
	// Event data remains available as .Data; recipient fields are explicitly namespaced.
	var rendered []RenderedNotification
	for _, tmpl := range input.Templates {
		if (tmpl.Channel == "email" && input.Email == "") || (tmpl.Channel == "sms" && input.Phone == "") {
			continue
		}
		body, err := renderBody(tmpl.Channel, tmpl.Body, ctx)
		if err != nil {
			return nil, fmt.Errorf("%w: render %s body: %v", ErrPermanentProcessing, tmpl.Channel, err)
		}
		subject := ""
		if tmpl.Subject != "" {
			subject, err = renderText(tmpl.Channel+" subject", tmpl.Subject, ctx)
			if err != nil {
				return nil, fmt.Errorf("%w: render %s subject: %v", ErrPermanentProcessing, tmpl.Channel, err)
			}
		}
		rendered = append(rendered, RenderedNotification{Channel: tmpl.Channel, Subject: subject, Body: body})
	}
	return rendered, nil
}

func renderBody(channel, source string, ctx templateContext) (string, error) {
	if channel != "email" {
		return renderText(channel+" body", source, ctx)
	}
	tmpl, err := template.New("email body").Option("missingkey=error").Parse(source)
	if err != nil {
		return "", err
	}
	var out strings.Builder
	err = tmpl.Execute(&out, ctx)
	return out.String(), err
}

func renderText(name, source string, ctx templateContext) (string, error) {
	tmpl, err := texttemplate.New(name).Option("missingkey=error").Parse(source)
	if err != nil {
		return "", err
	}
	var out strings.Builder
	err = tmpl.Execute(&out, ctx)
	return out.String(), err
}
