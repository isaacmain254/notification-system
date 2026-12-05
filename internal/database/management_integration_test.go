//go:build integration

package database_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/isaacmain254/notification-system/internal/database"
	"github.com/isaacmain254/notification-system/internal/database/sqlc"
)

func TestManagementRepositoryScopesAndUpdatesResources(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to a dedicated database with migrations applied")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	repo := database.NewRepository(pool)
	suffix := fmt.Sprintf("management-%d", time.Now().UnixNano())
	app, err := repo.CreateApplication(ctx, "management integration", suffix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanupApplication(pool, app.ID) })
	otherApp, err := repo.CreateApplication(ctx, "other management integration", suffix+"-other")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanupApplication(pool, otherApp.ID) })
	recipient, err := repo.UpsertRecipient(ctx, sqlc.UpsertRecipientParams{
		ApplicationID: app.ID, ExternalUserID: suffix,
	})
	if err != nil {
		t.Fatal(err)
	}
	event, err := repo.CreateEvent(ctx, sqlc.CreateEventParams{
		ApplicationID: app.ID, RecipientID: recipient.ID,
		EventType: "management.test", IdempotencyKey: suffix,
		Payload: []byte(`{"subject":"test"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	eventID := managedTestUUID(event.ID)
	if _, err := repo.GetEventForApplication(ctx, otherApp.ID, eventID); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("cross-application event lookup error = %v, want no rows", err)
	}
	if err := repo.Ready(ctx); err != nil {
		t.Fatalf("readiness check: %v", err)
	}

	template, err := repo.CreateManagedTemplate(ctx, app.ID, "management.test", "email",
		pgtype.Text{String: "Subject", Valid: true}, "Body")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.GetManagedTemplate(ctx, otherApp.ID, managedTestUUID(template.ID)); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("cross-application template lookup error = %v, want no rows", err)
	}
	body := "Updated body"
	active := false
	updated, err := repo.UpdateManagedTemplate(ctx, app.ID, managedTestUUID(template.ID), database.ManagedTemplateUpdate{
		Body: &body, IsActive: &active,
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Body != body || updated.IsActive {
		t.Fatalf("updated template body/active = %q/%t", updated.Body, updated.IsActive)
	}
	templates, err := repo.ListManagedTemplates(ctx, app.ID, "management.test", &active)
	if err != nil || len(templates) != 1 || templates[0].ID != template.ID {
		t.Fatalf("list inactive template = %#v, error=%v", templates, err)
	}
	if _, err := repo.DeactivateManagedTemplate(ctx, otherApp.ID, managedTestUUID(template.ID)); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("cross-application template delete error = %v, want no rows", err)
	}

	email, err := repo.CreateNotification(ctx, sqlc.CreateNotificationParams{
		EventID: event.ID, RecipientID: recipient.ID, Channel: "email", Status: "failed",
		RenderedSubject: pgtype.Text{String: "Subject", Valid: true}, RenderedBody: "Failed email",
	})
	if err != nil {
		t.Fatal(err)
	}
	inApp, err := repo.CreateNotification(ctx, sqlc.CreateNotificationParams{
		EventID: event.ID, RecipientID: recipient.ID, Channel: "inapp", Status: "pending",
		RenderedBody: "In-app message",
	})
	if err != nil {
		t.Fatal(err)
	}
	listed, total, err := repo.ListManagedNotifications(ctx, app.ID, recipient.ID, "inapp", "pending", 10, 0)
	if err != nil || total != 1 || len(listed) != 1 || listed[0].ID != inApp.ID {
		t.Fatalf("filtered notification list = %#v total=%d error=%v", listed, total, err)
	}
	if _, err := repo.GetManagedNotification(ctx, otherApp.ID, recipient.ID, managedTestUUID(email.ID)); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("cross-application notification lookup error = %v, want no rows", err)
	}
	read, err := repo.MarkManagedNotificationRead(ctx, app.ID, recipient.ID, managedTestUUID(inApp.ID))
	if err != nil || !read.ReadAt.Valid {
		t.Fatalf("mark in-app notification read = %#v, error=%v", read, err)
	}
	if _, err := repo.MarkManagedNotificationRead(ctx, app.ID, recipient.ID, managedTestUUID(email.ID)); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("mark email notification read error = %v, want no rows", err)
	}
	retried, err := repo.RetryManagedNotification(ctx, app.ID, recipient.ID, managedTestUUID(email.ID))
	if err != nil || retried.Status != "pending" || retried.RetryGeneration != 1 {
		t.Fatalf("retry notification = %#v, error=%v", retried, err)
	}
	if _, err := repo.RetryManagedNotification(ctx, otherApp.ID, recipient.ID, managedTestUUID(email.ID)); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("cross-application retry error = %v, want no rows", err)
	}
	if _, err := repo.RetryManagedNotification(ctx, app.ID, recipient.ID, managedTestUUID(email.ID)); !errors.Is(err, database.ErrManagedNotificationNotRetryable) {
		t.Fatalf("repeat retry error = %v, want not-retryable", err)
	}
	var retryOutboxCount int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM outbox_messages
		WHERE aggregate_id = $1 AND message_type = 'notification.deliver'`, email.ID).Scan(&retryOutboxCount); err != nil {
		t.Fatal(err)
	}
	if retryOutboxCount != 1 {
		t.Fatalf("manual retry outbox rows = %d, want 1", retryOutboxCount)
	}
}

func managedTestUUID(id pgtype.UUID) string {
	b := id.Bytes
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
