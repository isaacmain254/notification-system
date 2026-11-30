package database

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/isaacmain254/notification-system/internal/database/sqlc"
	"github.com/isaacmain254/notification-system/internal/delivery"
	"github.com/isaacmain254/notification-system/internal/events"
	"github.com/isaacmain254/notification-system/internal/messaging"
)

// Repository exposes application-oriented persistence operations backed by sqlc.
type Repository struct {
	pool    *pgxpool.Pool
	db      sqlc.DBTX
	queries *sqlc.Queries
}

func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool, db: pool, queries: sqlc.New(pool)}
}

func (r *Repository) CreateApplication(ctx context.Context, name, apiKeyHash string) (sqlc.Application, error) {
	return r.queries.CreateApplication(ctx, sqlc.CreateApplicationParams{Name: name, ApiKeyHash: apiKeyHash})
}

func (r *Repository) GetApplication(ctx context.Context, id pgtype.UUID) (sqlc.Application, error) {
	return r.queries.GetApplicationByID(ctx, id)
}

func (r *Repository) GetActiveApplicationByAPIKeyHash(ctx context.Context, hash string) (sqlc.Application, error) {
	return r.queries.GetActiveApplicationByAPIKeyHash(ctx, hash)
}

func (r *Repository) LookupActiveApplicationID(ctx context.Context, hash string) (pgtype.UUID, error) {
	app, err := r.GetActiveApplicationByAPIKeyHash(ctx, hash)
	return app.ID, err
}

func (r *Repository) UpsertRecipient(ctx context.Context, arg sqlc.UpsertRecipientParams) (sqlc.Recipient, error) {
	return r.queries.UpsertRecipient(ctx, arg)
}

func (r *Repository) GetRecipient(ctx context.Context, applicationID pgtype.UUID, externalUserID string) (sqlc.Recipient, error) {
	return r.queries.GetRecipientByExternalID(ctx, sqlc.GetRecipientByExternalIDParams{
		ApplicationID: applicationID, ExternalUserID: externalUserID,
	})
}

func (r *Repository) CreateEvent(ctx context.Context, arg sqlc.CreateEventParams) (sqlc.Event, error) {
	return r.queries.CreateEvent(ctx, arg)
}

func (r *Repository) PersistEvent(ctx context.Context, applicationID pgtype.UUID, command events.PersistCommand) (string, error) {
	var eventID string
	errReplay := errors.New("idempotent event replay")
	err := r.WithTx(ctx, func(txRepo *Repository) error {
		recipient, err := txRepo.UpsertRecipient(ctx, sqlc.UpsertRecipientParams{
			ApplicationID:  applicationID,
			ExternalUserID: command.Recipient.ExternalUserID,
			Email:          nullableText(command.Recipient.Email),
			Phone:          nullableText(command.Recipient.Phone),
		})
		if err != nil {
			return fmt.Errorf("upsert event recipient: %w", err)
		}

		event, err := txRepo.queries.InsertEventIfAbsent(ctx, sqlc.InsertEventIfAbsentParams{
			ApplicationID: applicationID, RecipientID: recipient.ID,
			EventType: command.EventType, IdempotencyKey: command.IdempotencyKey,
			Payload: command.DataJSON, RequestHash: command.RequestHash,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			existing, lookupErr := txRepo.queries.GetEventByIdempotencyKey(ctx, sqlc.GetEventByIdempotencyKeyParams{
				ApplicationID: applicationID, IdempotencyKey: command.IdempotencyKey,
			})
			if lookupErr != nil {
				return fmt.Errorf("load event for idempotency check: %w", lookupErr)
			}
			if existing.RequestHash != command.RequestHash {
				return events.ErrIdempotencyConflict
			}
			eventID = uuidString(existing.ID)
			return errReplay // Roll back recipient timestamp or any incidental changes on replay.
		}
		if err != nil {
			return fmt.Errorf("insert event: %w", err)
		}

		message, err := json.Marshal(struct {
			Version       int             `json:"version"`
			EventID       string          `json:"event_id"`
			ApplicationID string          `json:"application_id"`
			EventType     string          `json:"event_type"`
			RecipientID   string          `json:"recipient_id"`
			OccurredAt    time.Time       `json:"occurred_at"`
			Data          json.RawMessage `json:"data"`
		}{
			Version: 1, EventID: uuidString(event.ID), ApplicationID: uuidString(applicationID),
			EventType: event.EventType, RecipientID: uuidString(recipient.ID),
			OccurredAt: event.CreatedAt.Time, Data: command.DataJSON,
		})
		if err != nil {
			return fmt.Errorf("encode event outbox message: %w", err)
		}
		if _, err := txRepo.EnqueueOutboxMessage(ctx, sqlc.EnqueueOutboxMessageParams{
			MessageType: "event.received", AggregateID: event.ID,
			RoutingKey: "event." + event.EventType, Payload: message,
		}); err != nil {
			return fmt.Errorf("enqueue event outbox message: %w", err)
		}
		eventID = uuidString(event.ID)
		return nil
	})
	if errors.Is(err, errReplay) {
		return eventID, nil
	}
	if err != nil {
		return "", err
	}
	return eventID, nil
}

func nullableText(value string) pgtype.Text {
	return pgtype.Text{String: value, Valid: value != ""}
}

func uuidString(value pgtype.UUID) string {
	b := value.Bytes
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func (r *Repository) GetEvent(ctx context.Context, id pgtype.UUID) (sqlc.Event, error) {
	return r.queries.GetEventByID(ctx, id)
}

func (r *Repository) SetEventStatus(ctx context.Context, id pgtype.UUID, status string) (int64, error) {
	return r.queries.SetEventStatus(ctx, sqlc.SetEventStatusParams{ID: id, Status: status})
}

// ProcessEvent locks the event and commits rendered notifications, their delivery
// outbox rows, and the processed status atomically. The renderer runs while the
// event row is locked so duplicate broker deliveries cannot create duplicates.
func (r *Repository) ProcessEvent(ctx context.Context, eventID string, render func(events.ProcessData) ([]events.RenderedNotification, error)) error {
	var id pgtype.UUID
	if err := id.Scan(eventID); err != nil {
		return fmt.Errorf("parse event ID: %w", err)
	}
	return r.WithTx(ctx, func(tx *Repository) error {
		var input events.ProcessData
		var status string
		err := tx.db.QueryRow(ctx, `
			SELECT e.id::text, e.application_id::text, e.event_type, e.payload,
			       r.id::text, r.external_user_id, COALESCE(r.email, ''), COALESCE(r.phone, ''), e.status
			FROM events e JOIN recipients r ON r.id = e.recipient_id
			WHERE e.id = $1 FOR UPDATE OF e`, id).Scan(
			&input.EventID, &input.ApplicationID, &input.EventType, &input.Payload,
			&input.RecipientID, &input.ExternalUserID, &input.Email, &input.Phone, &status)
		if err != nil {
			return fmt.Errorf("load and lock event: %w", err)
		}
		if status == "processed" || status == "failed" {
			return nil
		}
		if status != "pending" && status != "processing" {
			return fmt.Errorf("event has unexpected status %q", status)
		}
		if _, err := tx.db.Exec(ctx, `UPDATE events SET status = 'processing' WHERE id = $1`, id); err != nil {
			return fmt.Errorf("mark event processing: %w", err)
		}
		rows, err := tx.db.Query(ctx, `SELECT channel, COALESCE(subject, ''), body FROM templates WHERE application_id = $1 AND event_type = $2 AND is_active = TRUE ORDER BY channel`, idFromString(input.ApplicationID), input.EventType)
		if err != nil {
			return fmt.Errorf("load active templates: %w", err)
		}
		for rows.Next() {
			var tmpl events.ProcessTemplate
			if err := rows.Scan(&tmpl.Channel, &tmpl.Subject, &tmpl.Body); err != nil {
				rows.Close()
				return fmt.Errorf("scan active template: %w", err)
			}
			input.Templates = append(input.Templates, tmpl)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("read active templates: %w", err)
		}
		rows.Close()
		notifications, err := render(input)
		if err != nil {
			return err
		}
		for _, notification := range notifications {
			var notificationID string
			err := tx.db.QueryRow(ctx, `
				INSERT INTO notifications (event_id, recipient_id, channel, status, rendered_subject, rendered_body)
				VALUES ($1, $2, $3, 'pending', NULLIF($4, ''), $5)
				ON CONFLICT (event_id, channel) DO NOTHING RETURNING id::text`,
				id, idFromString(input.RecipientID), notification.Channel, notification.Subject, notification.Body).Scan(&notificationID)
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			if err != nil {
				return fmt.Errorf("create %s notification: %w", notification.Channel, err)
			}
			if notification.Channel == "email" || notification.Channel == "sms" {
				payload, err := json.Marshal(struct {
					Version        int    `json:"version"`
					NotificationID string `json:"notification_id"`
					RecipientID    string `json:"recipient_id"`
					Channel        string `json:"channel"`
					Generation     int32  `json:"generation"`
					Attempt        int32  `json:"attempt"`
				}{1, notificationID, input.RecipientID, notification.Channel, 0, 1})
				if err != nil {
					return fmt.Errorf("encode delivery message: %w", err)
				}
				if _, err := tx.db.Exec(ctx, `INSERT INTO outbox_messages (message_type, aggregate_id, routing_key, payload) VALUES ('notification.deliver', $1, $2, $3)`, idFromString(notificationID), notification.Channel, payload); err != nil {
					return fmt.Errorf("enqueue %s delivery: %w", notification.Channel, err)
				}
			}
		}
		if _, err := tx.db.Exec(ctx, `UPDATE events SET status = 'processed', processed_at = now() WHERE id = $1`, id); err != nil {
			return fmt.Errorf("mark event processed: %w", err)
		}
		return nil
	})
}

func idFromString(value string) pgtype.UUID {
	var id pgtype.UUID
	_ = id.Scan(value)
	return id
}

func (r *Repository) MarkEventFailed(ctx context.Context, eventID string) error {
	var id pgtype.UUID
	if err := id.Scan(eventID); err != nil {
		return fmt.Errorf("parse event ID: %w", err)
	}
	if _, err := r.pool.Exec(ctx, `UPDATE events SET status = 'failed' WHERE id = $1 AND status <> 'processed'`, id); err != nil {
		return fmt.Errorf("mark event failed: %w", err)
	}
	return nil
}

func (r *Repository) CreateTemplate(ctx context.Context, arg sqlc.CreateTemplateParams) (sqlc.Template, error) {
	return r.queries.CreateTemplate(ctx, arg)
}

func (r *Repository) ListActiveTemplates(ctx context.Context, applicationID pgtype.UUID, eventType string) ([]sqlc.Template, error) {
	return r.queries.ListActiveTemplatesForEvent(ctx, sqlc.ListActiveTemplatesForEventParams{
		ApplicationID: applicationID, EventType: eventType,
	})
}

func (r *Repository) CreateNotification(ctx context.Context, arg sqlc.CreateNotificationParams) (sqlc.Notification, error) {
	return r.queries.CreateNotification(ctx, arg)
}

func (r *Repository) ListNotifications(ctx context.Context, recipientID pgtype.UUID, limit, offset int32) ([]sqlc.Notification, error) {
	return r.queries.ListNotificationsForRecipient(ctx, sqlc.ListNotificationsForRecipientParams{
		RecipientID: recipientID, Limit: limit, Offset: offset,
	})
}

func (r *Repository) MarkNotificationRead(ctx context.Context, notificationID, recipientID pgtype.UUID) (int64, error) {
	return r.queries.MarkNotificationRead(ctx, sqlc.MarkNotificationReadParams{
		ID: notificationID, RecipientID: recipientID,
	})
}

// ClaimDelivery moves a pending notification to processing and reserves its
// next attempt number while holding a row lock against concurrent consumers.
func (r *Repository) ClaimDelivery(ctx context.Context, notificationID, channel string, generation, retryAttempt int32, leaseSeconds float64) (delivery.Notification, bool, error) {
	var id pgtype.UUID
	if err := id.Scan(notificationID); err != nil {
		return delivery.Notification{}, false, fmt.Errorf("parse notification ID: %w", err)
	}
	var result delivery.Notification
	claimed := false
	err := r.WithTx(ctx, func(tx *Repository) error {
		var status string
		var leaseExpired bool
		var currentGeneration, nextCycleAttempt int32
		err := tx.db.QueryRow(ctx, `
			SELECT n.status, n.channel, n.id::text, n.recipient_id::text, n.retry_generation,
			       COALESCE(n.rendered_subject, ''), n.rendered_body,
			       COALESCE(r.email, ''), COALESCE(r.phone, ''),
			       (SELECT count(*)::int FROM delivery_attempts a WHERE a.notification_id = n.id) + 1,
			       (SELECT count(*)::int FROM delivery_attempts a WHERE a.notification_id = n.id AND a.retry_generation = n.retry_generation) + 1,
		       n.updated_at < now() - make_interval(secs => $2)
			FROM notifications n JOIN recipients r ON r.id = n.recipient_id
			WHERE n.id = $1 FOR UPDATE OF n`, id, leaseSeconds).Scan(
			&status, &result.Channel, &result.ID, &result.RecipientID, &currentGeneration,
			&result.Subject, &result.Body, &result.Email, &result.Phone, &result.AttemptNumber,
			&nextCycleAttempt, &leaseExpired)
		if err != nil {
			return fmt.Errorf("load delivery notification: %w", err)
		}
		if currentGeneration != generation || nextCycleAttempt != retryAttempt {
			return nil
		}
		if status == "processing" && !leaseExpired {
			return fmt.Errorf("%w: %s", delivery.ErrDeliveryInProgress, notificationID)
		}
		if status != "pending" && status != "processing" {
			return nil
		}
		if result.Channel != channel {
			return fmt.Errorf("notification channel %q does not match queue %q", result.Channel, channel)
		}
		result.RetryGeneration = currentGeneration
		result.RetryAttempt = retryAttempt
		if _, err := tx.db.Exec(ctx, `UPDATE notifications SET status = 'processing', updated_at = now() WHERE id = $1`, id); err != nil {
			return fmt.Errorf("mark notification processing: %w", err)
		}
		claimed = true
		return nil
	})
	return result, claimed, err
}

// CompleteDelivery persists the provider outcome and notification state together.
func (r *Repository) CompleteDelivery(ctx context.Context, notification delivery.Notification, attemptStatus, provider, providerMessageID, errorMessage string, policy delivery.RetryPolicy) error {
	if attemptStatus != "succeeded" && attemptStatus != "failed" {
		return fmt.Errorf("invalid delivery attempt status %q", attemptStatus)
	}
	var id pgtype.UUID
	if err := id.Scan(notification.ID); err != nil {
		return fmt.Errorf("parse notification ID: %w", err)
	}
	if len([]rune(errorMessage)) > 2000 {
		errorMessage = string([]rune(errorMessage)[:2000])
	}
	return r.WithTx(ctx, func(tx *Repository) error {
		var currentGeneration int32
		var currentStatus string
		if err := tx.db.QueryRow(ctx, `SELECT status, retry_generation FROM notifications WHERE id=$1 FOR UPDATE`, id).Scan(&currentStatus, &currentGeneration); err != nil {
			return fmt.Errorf("lock notification completion: %w", err)
		}
		if currentStatus != "processing" || currentGeneration != notification.RetryGeneration {
			return fmt.Errorf("notification %s is not in the claimed generation", notification.ID)
		}
		_, err := tx.db.Exec(ctx, `
			INSERT INTO delivery_attempts (notification_id, attempt_number, retry_generation, status, provider, provider_message_id, error_message)
			VALUES ($1, $2, $3, $4, NULLIF($5, ''), NULLIF($6, ''), NULLIF($7, ''))`,
			id, notification.AttemptNumber, notification.RetryGeneration, attemptStatus, provider, providerMessageID, errorMessage)
		if err != nil {
			return fmt.Errorf("record delivery attempt: %w", err)
		}
		status := "delivered"
		if attemptStatus == "failed" {
			status = "failed"
		}
		if attemptStatus == "failed" && int(notification.RetryAttempt) < policy.MaxAttempts {
			delayIndex := int(notification.RetryAttempt) - 1
			if delayIndex < 0 || delayIndex >= len(policy.Delays) {
				return fmt.Errorf("retry policy has no delay for attempt %d", notification.RetryAttempt)
			}
			status = "pending"
			message, err := json.Marshal(messaging.DeliveryMessage{
				Version: 1, NotificationID: notification.ID, RecipientID: notification.RecipientID,
				Channel: notification.Channel, Generation: notification.RetryGeneration, Attempt: notification.RetryAttempt + 1,
			})
			if err != nil {
				return fmt.Errorf("encode retry message: %w", err)
			}
			if _, err := tx.db.Exec(ctx, `INSERT INTO outbox_messages (message_type, aggregate_id, routing_key, payload) VALUES ($1, $2, $3, $4)`,
				messaging.DeliveryRetryType, id, deliveryRetryRoutingKey(notification.Channel, delayIndex+1), message); err != nil {
				return fmt.Errorf("enqueue delayed delivery retry: %w", err)
			}
		} else if attemptStatus == "failed" {
			message, err := json.Marshal(messaging.DeliveryMessage{
				Version: 1, NotificationID: notification.ID, RecipientID: notification.RecipientID,
				Channel: notification.Channel, Generation: notification.RetryGeneration,
				Attempt: notification.RetryAttempt, Failure: errorMessage,
			})
			if err != nil {
				return fmt.Errorf("encode exhausted delivery message: %w", err)
			}
			if _, err := tx.db.Exec(ctx, `INSERT INTO outbox_messages (message_type, aggregate_id, routing_key, payload) VALUES ($1, $2, $3, $4)`,
				messaging.DeadLetterMessageType, id, notification.Channel, message); err != nil {
				return fmt.Errorf("enqueue exhausted delivery dead-letter: %w", err)
			}
		}
		if _, err := tx.db.Exec(ctx, `UPDATE notifications SET status=$2, updated_at=now() WHERE id=$1`, id, status); err != nil {
			return fmt.Errorf("update notification status: %w", err)
		}
		return nil
	})
}

func deliveryRetryRoutingKey(channel string, delayIndex int) string {
	return fmt.Sprintf("%s.%d", channel, delayIndex)
}

func (r *Repository) RetryFailedNotification(ctx context.Context, notificationID string) error {
	var id pgtype.UUID
	if err := id.Scan(notificationID); err != nil {
		return fmt.Errorf("parse notification ID: %w", err)
	}
	return r.WithTx(ctx, func(tx *Repository) error {
		var channel, status string
		var recipientID string
		var generation int32
		if err := tx.db.QueryRow(ctx, `SELECT status, channel, recipient_id::text, retry_generation FROM notifications WHERE id=$1 FOR UPDATE`, id).Scan(&status, &channel, &recipientID, &generation); err != nil {
			return fmt.Errorf("load notification for manual retry: %w", err)
		}
		if status != "failed" || (channel != "email" && channel != "sms") {
			return delivery.ErrNotificationNotRetryable
		}
		generation++
		message, err := json.Marshal(messaging.DeliveryMessage{
			Version: 1, NotificationID: notificationID, RecipientID: recipientID,
			Channel: channel, Generation: generation, Attempt: 1,
		})
		if err != nil {
			return fmt.Errorf("encode manual retry message: %w", err)
		}
		if _, err := tx.db.Exec(ctx, `UPDATE notifications SET status='pending', retry_generation=$2, updated_at=now() WHERE id=$1`, id, generation); err != nil {
			return fmt.Errorf("reset failed notification for manual retry: %w", err)
		}
		if _, err := tx.db.Exec(ctx, `INSERT INTO outbox_messages (message_type, aggregate_id, routing_key, payload) VALUES ($1, $2, $3, $4)`, messaging.DeliveryMessageType, id, channel, message); err != nil {
			return fmt.Errorf("enqueue manual retry: %w", err)
		}
		return nil
	})
}

func (r *Repository) CreateDeliveryAttempt(ctx context.Context, arg sqlc.CreateDeliveryAttemptParams) (sqlc.DeliveryAttempt, error) {
	return r.queries.CreateDeliveryAttempt(ctx, arg)
}

func (r *Repository) ListDeliveryAttempts(ctx context.Context, notificationID pgtype.UUID) ([]sqlc.DeliveryAttempt, error) {
	return r.queries.ListDeliveryAttempts(ctx, notificationID)
}

func (r *Repository) EnqueueOutboxMessage(ctx context.Context, arg sqlc.EnqueueOutboxMessageParams) (sqlc.OutboxMessage, error) {
	return r.queries.EnqueueOutboxMessage(ctx, arg)
}

func (r *Repository) ClaimOutboxMessages(ctx context.Context, limit int32, leaseSeconds float64) ([]sqlc.OutboxMessage, error) {
	return r.queries.ClaimOutboxMessages(ctx, sqlc.ClaimOutboxMessagesParams{Limit: limit, Secs: leaseSeconds})
}

func (r *Repository) MarkOutboxMessagePublished(ctx context.Context, id pgtype.UUID) (int64, error) {
	return r.queries.MarkOutboxMessagePublished(ctx, id)
}

func (r *Repository) RecordOutboxPublishFailure(ctx context.Context, id pgtype.UUID, message string) (int64, error) {
	return r.queries.RecordOutboxPublishFailure(ctx, sqlc.RecordOutboxPublishFailureParams{
		ID: id, LastError: pgtype.Text{String: message, Valid: true},
	})
}

// WithTx runs fn with a repository whose queries participate in the same transaction.
func (r *Repository) WithTx(ctx context.Context, fn func(*Repository) error) error {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := fn(&Repository{pool: r.pool, db: tx, queries: r.queries.WithTx(tx)}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
