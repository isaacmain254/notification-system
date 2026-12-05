package database

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/isaacmain254/notification-system/internal/database/sqlc"
	"github.com/isaacmain254/notification-system/internal/messaging"
)

func (r *Repository) Ready(ctx context.Context) error {
	if err := r.pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping database: %w", err)
	}
	return nil
}

func (r *Repository) CountUnpublishedOutboxMessages(ctx context.Context) (int64, error) {
	var count int64
	if err := r.db.QueryRow(ctx, `SELECT count(*) FROM outbox_messages WHERE published_at IS NULL`).Scan(&count); err != nil {
		return 0, fmt.Errorf("count unpublished outbox messages: %w", err)
	}
	return count, nil
}

func (r *Repository) GetEventForApplication(ctx context.Context, applicationID pgtype.UUID, eventID string) (sqlc.Event, error) {
	id, err := parseUUID(eventID)
	if err != nil {
		return sqlc.Event{}, fmt.Errorf("parse event ID: %w", err)
	}
	var event sqlc.Event
	err = r.db.QueryRow(ctx, `
		SELECT id, application_id, recipient_id, event_type, idempotency_key,
		       payload, status, created_at, processed_at, request_hash
		FROM events
		WHERE id = $1 AND application_id = $2`, id, applicationID).Scan(
		&event.ID, &event.ApplicationID, &event.RecipientID, &event.EventType,
		&event.IdempotencyKey, &event.Payload, &event.Status, &event.CreatedAt,
		&event.ProcessedAt, &event.RequestHash,
	)
	if err != nil {
		return sqlc.Event{}, fmt.Errorf("get event: %w", err)
	}
	return event, nil
}

func (r *Repository) CreateManagedTemplate(
	ctx context.Context,
	applicationID pgtype.UUID,
	eventType, channel string,
	subject pgtype.Text,
	body string,
) (sqlc.Template, error) {
	template, err := r.queries.CreateTemplate(ctx, sqlc.CreateTemplateParams{
		ApplicationID: applicationID,
		EventType:     eventType,
		Channel:       channel,
		Subject:       subject,
		Body:          body,
		IsActive:      true,
	})
	if err != nil {
		return sqlc.Template{}, fmt.Errorf("create template: %w", err)
	}
	return template, nil
}

func (r *Repository) ListManagedTemplates(
	ctx context.Context,
	applicationID pgtype.UUID,
	eventType string,
	active *bool,
) ([]sqlc.Template, error) {
	var activeFilter pgtype.Bool
	if active != nil {
		activeFilter = pgtype.Bool{Bool: *active, Valid: true}
	}
	rows, err := r.db.Query(ctx, `
		SELECT id, application_id, event_type, channel, subject, body, is_active, created_at, updated_at
		FROM templates
		WHERE application_id = $1
		  AND ($2 = '' OR event_type = $2)
		  AND ($3::boolean IS NULL OR is_active = $3)
		ORDER BY event_type, channel, created_at DESC`, applicationID, eventType, activeFilter)
	if err != nil {
		return nil, fmt.Errorf("list templates: %w", err)
	}
	defer rows.Close()
	templates := make([]sqlc.Template, 0)
	for rows.Next() {
		var template sqlc.Template
		if err := rows.Scan(
			&template.ID, &template.ApplicationID, &template.EventType,
			&template.Channel, &template.Subject, &template.Body,
			&template.IsActive, &template.CreatedAt, &template.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan template: %w", err)
		}
		templates = append(templates, template)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read templates: %w", err)
	}
	return templates, nil
}

func (r *Repository) GetManagedTemplate(ctx context.Context, applicationID pgtype.UUID, templateID string) (sqlc.Template, error) {
	id, err := parseUUID(templateID)
	if err != nil {
		return sqlc.Template{}, fmt.Errorf("parse template ID: %w", err)
	}
	var template sqlc.Template
	err = r.db.QueryRow(ctx, `
		SELECT id, application_id, event_type, channel, subject, body, is_active, created_at, updated_at
		FROM templates
		WHERE id = $1 AND application_id = $2`, id, applicationID).Scan(
		&template.ID, &template.ApplicationID, &template.EventType,
		&template.Channel, &template.Subject, &template.Body,
		&template.IsActive, &template.CreatedAt, &template.UpdatedAt,
	)
	if err != nil {
		return sqlc.Template{}, fmt.Errorf("get template: %w", err)
	}
	return template, nil
}

type ManagedTemplateUpdate struct {
	EventType *string
	Channel   *string
	Subject   *pgtype.Text
	Body      *string
	IsActive  *bool
}

func (r *Repository) UpdateManagedTemplate(
	ctx context.Context,
	applicationID pgtype.UUID,
	templateID string,
	update ManagedTemplateUpdate,
) (sqlc.Template, error) {
	id, err := parseUUID(templateID)
	if err != nil {
		return sqlc.Template{}, fmt.Errorf("parse template ID: %w", err)
	}
	sets := make([]string, 0, 5)
	args := make([]any, 0, 7)
	add := func(column string, value any) {
		args = append(args, value)
		sets = append(sets, fmt.Sprintf("%s = $%d", column, len(args)))
	}
	if update.EventType != nil {
		add("event_type", *update.EventType)
	}
	if update.Channel != nil {
		add("channel", *update.Channel)
	}
	if update.Subject != nil {
		add("subject", *update.Subject)
	}
	if update.Body != nil {
		add("body", *update.Body)
	}
	if update.IsActive != nil {
		add("is_active", *update.IsActive)
	}
	if len(sets) == 0 {
		return r.GetManagedTemplate(ctx, applicationID, templateID)
	}
	args = append(args, id, applicationID)
	query := fmt.Sprintf(`
		UPDATE templates
		SET %s, updated_at = now()
		WHERE id = $%d AND application_id = $%d
		RETURNING id, application_id, event_type, channel, subject, body, is_active, created_at, updated_at`,
		strings.Join(sets, ", "), len(args)-1, len(args))
	var template sqlc.Template
	err = r.db.QueryRow(ctx, query, args...).Scan(
		&template.ID, &template.ApplicationID, &template.EventType,
		&template.Channel, &template.Subject, &template.Body,
		&template.IsActive, &template.CreatedAt, &template.UpdatedAt,
	)
	if err != nil {
		return sqlc.Template{}, fmt.Errorf("update template: %w", err)
	}
	return template, nil
}

func (r *Repository) DeactivateManagedTemplate(ctx context.Context, applicationID pgtype.UUID, templateID string) (sqlc.Template, error) {
	id, err := parseUUID(templateID)
	if err != nil {
		return sqlc.Template{}, fmt.Errorf("parse template ID: %w", err)
	}
	var template sqlc.Template
	err = r.db.QueryRow(ctx, `
		UPDATE templates SET is_active = FALSE, updated_at = now()
		WHERE id = $1 AND application_id = $2
		RETURNING id, application_id, event_type, channel, subject, body, is_active, created_at, updated_at`,
		id, applicationID).Scan(
		&template.ID, &template.ApplicationID, &template.EventType,
		&template.Channel, &template.Subject, &template.Body,
		&template.IsActive, &template.CreatedAt, &template.UpdatedAt,
	)
	if err != nil {
		return sqlc.Template{}, fmt.Errorf("deactivate template: %w", err)
	}
	return template, nil
}

func (r *Repository) ResolveManagedRecipient(ctx context.Context, applicationID pgtype.UUID, externalUserID string) (sqlc.Recipient, error) {
	recipient, err := r.GetRecipient(ctx, applicationID, externalUserID)
	if err != nil {
		return sqlc.Recipient{}, fmt.Errorf("resolve recipient: %w", err)
	}
	return recipient, nil
}

func (r *Repository) ListManagedNotifications(
	ctx context.Context,
	applicationID, recipientID pgtype.UUID,
	channel, status string,
	limit, offset int32,
) ([]sqlc.Notification, int64, error) {
	const scope = `
		FROM notifications n
		JOIN events e ON e.id = n.event_id
		WHERE e.application_id = $1 AND n.recipient_id = $2
		  AND ($3 = '' OR n.channel = $3)
		  AND ($4 = '' OR n.status = $4)`
	var total int64
	if err := r.db.QueryRow(ctx, "SELECT count(*) "+scope, applicationID, recipientID, channel, status).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count notifications: %w", err)
	}
	rows, err := r.db.Query(ctx, `
		SELECT n.id, n.event_id, n.recipient_id, n.channel, n.status,
		       n.rendered_subject, n.rendered_body, n.read_at, n.created_at,
		       n.updated_at, n.retry_generation `+scope+`
		ORDER BY n.created_at DESC, n.id
		LIMIT $5 OFFSET $6`,
		applicationID, recipientID, channel, status, limit, offset)
	if err != nil {
		return nil, 0, fmt.Errorf("list notifications: %w", err)
	}
	defer rows.Close()
	notifications := make([]sqlc.Notification, 0)
	for rows.Next() {
		var notification sqlc.Notification
		if err := rows.Scan(
			&notification.ID, &notification.EventID, &notification.RecipientID,
			&notification.Channel, &notification.Status, &notification.RenderedSubject,
			&notification.RenderedBody, &notification.ReadAt, &notification.CreatedAt,
			&notification.UpdatedAt, &notification.RetryGeneration,
		); err != nil {
			return nil, 0, fmt.Errorf("scan notification: %w", err)
		}
		notifications = append(notifications, notification)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read notifications: %w", err)
	}
	return notifications, total, nil
}

func (r *Repository) GetManagedNotification(
	ctx context.Context,
	applicationID, recipientID pgtype.UUID,
	notificationID string,
) (sqlc.Notification, error) {
	id, err := parseUUID(notificationID)
	if err != nil {
		return sqlc.Notification{}, fmt.Errorf("parse notification ID: %w", err)
	}
	var notification sqlc.Notification
	err = r.db.QueryRow(ctx, `
		SELECT n.id, n.event_id, n.recipient_id, n.channel, n.status,
		       n.rendered_subject, n.rendered_body, n.read_at, n.created_at,
		       n.updated_at, n.retry_generation
		FROM notifications n
		JOIN events e ON e.id = n.event_id
		WHERE n.id = $1 AND e.application_id = $2 AND n.recipient_id = $3`,
		id, applicationID, recipientID).Scan(
		&notification.ID, &notification.EventID, &notification.RecipientID,
		&notification.Channel, &notification.Status, &notification.RenderedSubject,
		&notification.RenderedBody, &notification.ReadAt, &notification.CreatedAt,
		&notification.UpdatedAt, &notification.RetryGeneration,
	)
	if err != nil {
		return sqlc.Notification{}, fmt.Errorf("get notification: %w", err)
	}
	return notification, nil
}

func (r *Repository) MarkManagedNotificationRead(
	ctx context.Context,
	applicationID, recipientID pgtype.UUID,
	notificationID string,
) (sqlc.Notification, error) {
	id, err := parseUUID(notificationID)
	if err != nil {
		return sqlc.Notification{}, fmt.Errorf("parse notification ID: %w", err)
	}
	var notification sqlc.Notification
	err = r.db.QueryRow(ctx, `
		UPDATE notifications n
		SET read_at = COALESCE(n.read_at, now()), updated_at = now()
		FROM events e
		WHERE n.id = $1 AND n.event_id = e.id
		  AND e.application_id = $2 AND n.recipient_id = $3 AND n.channel = 'inapp'
		RETURNING n.id, n.event_id, n.recipient_id, n.channel, n.status,
		          n.rendered_subject, n.rendered_body, n.read_at, n.created_at,
		          n.updated_at, n.retry_generation`,
		id, applicationID, recipientID).Scan(
		&notification.ID, &notification.EventID, &notification.RecipientID,
		&notification.Channel, &notification.Status, &notification.RenderedSubject,
		&notification.RenderedBody, &notification.ReadAt, &notification.CreatedAt,
		&notification.UpdatedAt, &notification.RetryGeneration,
	)
	if err != nil {
		return sqlc.Notification{}, fmt.Errorf("mark notification read: %w", err)
	}
	return notification, nil
}

func (r *Repository) RetryManagedNotification(
	ctx context.Context,
	applicationID, recipientID pgtype.UUID,
	notificationID string,
) (sqlc.Notification, error) {
	id, err := parseUUID(notificationID)
	if err != nil {
		return sqlc.Notification{}, fmt.Errorf("parse notification ID: %w", err)
	}
	var result sqlc.Notification
	err = r.WithTx(ctx, func(tx *Repository) error {
		var status, channel, recipientText string
		var generation int32
		err := tx.db.QueryRow(ctx, `
			SELECT n.status, n.channel, n.recipient_id::text, n.retry_generation
			FROM notifications n
			JOIN events e ON e.id = n.event_id
			WHERE n.id = $1 AND e.application_id = $2 AND n.recipient_id = $3
			FOR UPDATE OF n`, id, applicationID, recipientID).Scan(
			&status, &channel, &recipientText, &generation,
		)
		if err != nil {
			return fmt.Errorf("load notification for retry: %w", err)
		}
		if status != "failed" || (channel != "email" && channel != "sms") {
			return ErrManagedNotificationNotRetryable
		}
		generation++
		message, err := json.Marshal(messaging.DeliveryMessage{
			Version: 1, NotificationID: notificationID, RecipientID: recipientText,
			Channel: channel, Generation: generation, Attempt: 1,
		})
		if err != nil {
			return fmt.Errorf("encode manual retry message: %w", err)
		}
		if _, err := tx.db.Exec(ctx, `
			UPDATE notifications
			SET status = 'pending', retry_generation = $2, updated_at = now()
			WHERE id = $1`, id, generation); err != nil {
			return fmt.Errorf("reset failed notification for manual retry: %w", err)
		}
		if _, err := tx.db.Exec(ctx, `
			INSERT INTO outbox_messages (message_type, aggregate_id, routing_key, payload)
			VALUES ('notification.deliver', $1, $2, $3)`, id, channel, message); err != nil {
			return fmt.Errorf("enqueue manual retry: %w", err)
		}
		result, err = tx.queries.GetNotificationByID(ctx, id)
		if err != nil {
			return fmt.Errorf("load retried notification: %w", err)
		}
		return nil
	})
	if err != nil {
		return sqlc.Notification{}, err
	}
	return result, nil
}

var ErrManagedNotificationNotRetryable = errors.New("notification is not eligible for manual retry")

func parseUUID(value string) (pgtype.UUID, error) {
	var id pgtype.UUID
	if err := id.Scan(value); err != nil {
		return pgtype.UUID{}, err
	}
	return id, nil
}
