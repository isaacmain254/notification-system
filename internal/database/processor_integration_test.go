//go:build integration

package database_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/isaacmain254/notification-system/internal/database"
	"github.com/isaacmain254/notification-system/internal/database/sqlc"
	"github.com/isaacmain254/notification-system/internal/delivery"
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
	t.Cleanup(pool.Close)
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
	} {
		if _, err := repo.CreateTemplate(ctx, tmpl); err != nil {
			t.Fatal(err)
		}
	}
	id := fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", event.ID.Bytes[0:4], event.ID.Bytes[4:6], event.ID.Bytes[6:8], event.ID.Bytes[8:10], event.ID.Bytes[10:16])
	processor := events.NewEventProcessor(repo)
	const duplicateDeliveries = 8
	start := make(chan struct{})
	processErrors := make(chan error, duplicateDeliveries)
	var processing sync.WaitGroup
	for range duplicateDeliveries {
		processing.Add(1)
		go func() {
			defer processing.Done()
			<-start
			processErrors <- processor.Process(ctx, id)
		}()
	}
	close(start)
	processing.Wait()
	close(processErrors)
	for err := range processErrors {
		if err != nil {
			t.Fatalf("concurrent duplicate event processing: %v", err)
		}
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
	inactiveEvent, err := repo.CreateEvent(ctx, sqlc.CreateEventParams{
		ApplicationID: app.ID, RecipientID: recipient.ID, EventType: "order.inactive",
		IdempotencyKey: suffix + "-inactive", Payload: []byte(`{"order_id":"ORD-10"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.CreateTemplate(ctx, sqlc.CreateTemplateParams{
		ApplicationID: app.ID, EventType: "order.inactive", Channel: "email",
		Subject: pgtype.Text{String: "inactive", Valid: true}, Body: "inactive", IsActive: false,
	}); err != nil {
		t.Fatal(err)
	}
	inactiveID := fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", inactiveEvent.ID.Bytes[0:4], inactiveEvent.ID.Bytes[4:6], inactiveEvent.ID.Bytes[6:8], inactiveEvent.ID.Bytes[8:10], inactiveEvent.ID.Bytes[10:16])
	if err := processor.Process(ctx, inactiveID); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE event_id = $1`, inactiveEvent.ID).Scan(&notificationCount); err != nil {
		t.Fatal(err)
	}
	if notificationCount != 0 {
		t.Fatalf("inactive template created %d notifications, want none", notificationCount)
	}

	var emailID, smsID string
	if err := pool.QueryRow(ctx, `SELECT id::text FROM notifications WHERE event_id = $1 AND channel = 'email'`, event.ID).Scan(&emailID); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT id::text FROM notifications WHERE event_id = $1 AND channel = 'sms'`, event.ID).Scan(&smsID); err != nil {
		t.Fatal(err)
	}
	type claimResult struct {
		notification delivery.Notification
		claimed      bool
		err          error
	}
	claimStart := make(chan struct{})
	claimResults := make(chan claimResult, duplicateDeliveries)
	var claiming sync.WaitGroup
	for range duplicateDeliveries {
		claiming.Add(1)
		go func() {
			defer claiming.Done()
			<-claimStart
			notification, claimed, err := repo.ClaimDelivery(ctx, emailID, "email", 0, 1, 60)
			claimResults <- claimResult{notification: notification, claimed: claimed, err: err}
		}()
	}
	close(claimStart)
	claiming.Wait()
	close(claimResults)
	var emailNotification delivery.Notification
	successfulClaims, inProgressClaims := 0, 0
	for result := range claimResults {
		switch {
		case result.err == nil && result.claimed:
			successfulClaims++
			emailNotification = result.notification
		case errors.Is(result.err, delivery.ErrDeliveryInProgress) && !result.claimed:
			inProgressClaims++
		default:
			t.Fatalf("unexpected concurrent delivery claim: claimed=%t error=%v", result.claimed, result.err)
		}
	}
	if successfulClaims != 1 || inProgressClaims != duplicateDeliveries-1 || emailNotification.AttemptNumber != 1 {
		t.Fatalf("concurrent delivery claims = successful:%d in-progress:%d attempt:%d",
			successfulClaims, inProgressClaims, emailNotification.AttemptNumber)
	}
	if _, err := pool.Exec(ctx, `UPDATE notifications SET updated_at=now()-interval '2 minutes' WHERE id=$1`, emailID); err != nil {
		t.Fatal(err)
	}
	recovered, claimed, err := repo.ClaimDelivery(ctx, emailID, "email", 0, 1, 60)
	if err != nil || !claimed {
		t.Fatalf("reclaim expired delivery lease = claimed %t error %v", claimed, err)
	}
	if err := repo.CompleteDelivery(ctx, recovered, "succeeded", "smtp", "<mail-id>", "", delivery.DefaultRetryPolicy()); err != nil {
		t.Fatal(err)
	}
	smsNotification, claimed, err := repo.ClaimDelivery(ctx, smsID, "sms", 0, 1, 60)
	if err != nil || !claimed || smsNotification.AttemptNumber != 1 {
		t.Fatalf("claim SMS delivery = %#v claimed %t error %v", smsNotification, claimed, err)
	}
	if err := repo.CompleteDelivery(ctx, smsNotification, "failed", "mock-sms", "", "simulated provider failure", delivery.DefaultRetryPolicy()); err != nil {
		t.Fatal(err)
	}
	var emailStatus, smsStatus, failure string
	if err := pool.QueryRow(ctx, `SELECT status FROM notifications WHERE id = $1`, emailID).Scan(&emailStatus); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM notifications WHERE id = $1`, smsID).Scan(&smsStatus); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT error_message FROM delivery_attempts WHERE notification_id = $1`, smsID).Scan(&failure); err != nil {
		t.Fatal(err)
	}
	if emailStatus != "delivered" || smsStatus != "pending" || failure != "simulated provider failure" {
		t.Fatalf("delivery statuses/errors = %q/%q/%q", emailStatus, smsStatus, failure)
	}
	for cycleAttempt := int32(2); cycleAttempt <= 5; cycleAttempt++ {
		notification, claimed, err := repo.ClaimDelivery(ctx, smsID, "sms", 0, cycleAttempt, 60)
		if err != nil || !claimed || notification.AttemptNumber != cycleAttempt {
			t.Fatalf("claim retry %d = %#v claimed=%t error=%v", cycleAttempt, notification, claimed, err)
		}
		if err := repo.CompleteDelivery(ctx, notification, "failed", "mock-sms", "", "simulated provider failure", delivery.DefaultRetryPolicy()); err != nil {
			t.Fatal(err)
		}
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM notifications WHERE id=$1`, smsID).Scan(&smsStatus); err != nil {
		t.Fatal(err)
	}
	if smsStatus != "failed" {
		t.Fatalf("exhausted SMS status = %q, want failed", smsStatus)
	}
	var retryOutboxCount, deadOutboxCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_messages WHERE aggregate_id=$1 AND message_type=$2`, smsID, "notification.retry").Scan(&retryOutboxCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox_messages WHERE aggregate_id=$1 AND message_type=$2`, smsID, "notification.dead").Scan(&deadOutboxCount); err != nil {
		t.Fatal(err)
	}
	if retryOutboxCount != 4 || deadOutboxCount != 1 {
		t.Fatalf("retry/dead-letter outbox = %d/%d, want 4/1", retryOutboxCount, deadOutboxCount)
	}
	if err := repo.RetryFailedNotification(ctx, smsID); err != nil {
		t.Fatalf("manual retry: %v", err)
	}
	manual, claimed, err := repo.ClaimDelivery(ctx, smsID, "sms", 1, 1, 60)
	if err != nil || !claimed || manual.AttemptNumber != 6 {
		t.Fatalf("claim manual retry = %#v claimed=%t error=%v", manual, claimed, err)
	}
	if err := repo.CompleteDelivery(ctx, manual, "succeeded", "mock-sms", "mock-manual", "", delivery.DefaultRetryPolicy()); err != nil {
		t.Fatal(err)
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
