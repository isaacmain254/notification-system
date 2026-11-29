//go:build integration

package database_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/isaacmain254/notification-system/internal/database"
	"github.com/isaacmain254/notification-system/internal/database/sqlc"
	"github.com/isaacmain254/notification-system/internal/events"
)

func TestEventProcessorPersistsNotificationsAndDeliveryOutboxOnce(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to a dedicated database with migrations applied")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	repo := database.NewRepository(pool)
	suffix := fmt.Sprintf("processor-%d", time.Now().UnixNano())
	app, err := repo.CreateApplication(ctx, "processor integration", suffix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanupApplication(pool, app.ID) })
	recipient, err := repo.UpsertRecipient(ctx, sqlc.UpsertRecipientParams{
		ApplicationID: app.ID, ExternalUserID: suffix,
		Email: pgtype.Text{String: "person@example.test", Valid: true},
		Phone: pgtype.Text{String: "+254700000000", Valid: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	event, err := repo.CreateEvent(ctx, sqlc.CreateEventParams{
		ApplicationID: app.ID, RecipientID: recipient.ID, EventType: "order.created",
		IdempotencyKey: suffix, Payload: []byte(`{"order_id":"ORD-9"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tmpl := range []sqlc.CreateTemplateParams{
		{ApplicationID: app.ID, EventType: "order.created", Channel: "email", Subject: pgtype.Text{String: "Order {{.Data.order_id}}", Valid: true}, Body: "<p>{{.Data.order_id}}</p>", IsActive: true},
		{ApplicationID: app.ID, EventType: "order.created", Channel: "sms", Body: "Order {{.Data.order_id}}", IsActive: true},
		{ApplicationID: app.ID, EventType: "order.created", Channel: "inapp", Body: "Order {{.Data.order_id}}", IsActive: true},
		{ApplicationID: app.ID, EventType: "order.created", Channel: "email", Subject: pgtype.Text{String: "inactive", Valid: true}, Body: "inactive", IsActive: false},
	} {
		if _, err := repo.CreateTemplate(ctx, tmpl); err != nil {
			t.Fatal(err)
		}
	}
	id := fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", event.ID.Bytes[0:4], event.ID.Bytes[4:6], event.ID.Bytes[6:8], event.ID.Bytes[8:10], event.ID.Bytes[10:16])
	processor := events.NewEventProcessor(repo)
	if err := processor.Process(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := processor.Process(ctx, id); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := pool.QueryRow(ctx, `SELECT status FROM events WHERE id = $1`, event.ID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "processed" {
		t.Fatalf("event status = %q", status)
	}
	var notificationCount, deliveryCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE event_id = $1`, event.ID).Scan(&notificationCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_messages WHERE aggregate_id IN (SELECT id FROM notifications WHERE event_id = $1)`, event.ID).Scan(&deliveryCount); err != nil {
		t.Fatal(err)
	}
	if notificationCount != 3 || deliveryCount != 2 {
		t.Fatalf("notifications/delivery outbox = %d/%d, want 3/2", notificationCount, deliveryCount)
	}

	badEvent, err := repo.CreateEvent(ctx, sqlc.CreateEventParams{
		ApplicationID: app.ID, RecipientID: recipient.ID, EventType: "order.invalid",
		IdempotencyKey: suffix + "-invalid", Payload: []byte(`{"order_id":"ORD-10"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.CreateTemplate(ctx, sqlc.CreateTemplateParams{
		ApplicationID: app.ID, EventType: "order.invalid", Channel: "inapp", Body: "{{.Data.missing}}", IsActive: true,
	}); err != nil {
		t.Fatal(err)
	}
	badID := fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", badEvent.ID.Bytes[0:4], badEvent.ID.Bytes[4:6], badEvent.ID.Bytes[6:8], badEvent.ID.Bytes[8:10], badEvent.ID.Bytes[10:16])
	if err := processor.Process(ctx, badID); err != nil {
		t.Fatalf("permanent template error should be recorded, not retried: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM events WHERE id = $1`, badEvent.ID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "failed" {
		t.Fatalf("invalid event status = %q, want failed", status)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE event_id = $1`, badEvent.ID).Scan(&notificationCount); err != nil {
		t.Fatal(err)
	}
	if notificationCount != 0 {
		t.Fatalf("invalid event created %d notifications, want none", notificationCount)
	}
}
