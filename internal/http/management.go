package http

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/isaacmain254/notification-system/internal/database"
	"github.com/isaacmain254/notification-system/internal/database/sqlc"
)

const (
	maxManagementRequestBytes = 128 << 10
	maxTemplateBodyBytes      = 64 << 10
	defaultPageLimit          = 20
	maxPageLimit              = 100
)

var managedEventTypePattern = regexp.MustCompile(`^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)+$`)

type ManagementAPI interface {
	Ready(context.Context) error
	GetEventForApplication(context.Context, pgtype.UUID, string) (sqlc.Event, error)
	CreateManagedTemplate(context.Context, pgtype.UUID, string, string, pgtype.Text, string) (sqlc.Template, error)
	ListManagedTemplates(context.Context, pgtype.UUID, string, *bool) ([]sqlc.Template, error)
	GetManagedTemplate(context.Context, pgtype.UUID, string) (sqlc.Template, error)
	UpdateManagedTemplate(context.Context, pgtype.UUID, string, database.ManagedTemplateUpdate) (sqlc.Template, error)
	DeactivateManagedTemplate(context.Context, pgtype.UUID, string) (sqlc.Template, error)
	ResolveManagedRecipient(context.Context, pgtype.UUID, string) (sqlc.Recipient, error)
	ListManagedNotifications(context.Context, pgtype.UUID, pgtype.UUID, string, string, int32, int32) ([]sqlc.Notification, int64, error)
	GetManagedNotification(context.Context, pgtype.UUID, pgtype.UUID, string) (sqlc.Notification, error)
	MarkManagedNotificationRead(context.Context, pgtype.UUID, pgtype.UUID, string) (sqlc.Notification, error)
	RetryManagedNotification(context.Context, pgtype.UUID, pgtype.UUID, string) (sqlc.Notification, error)
}

type ManagementHandler struct {
	store  ManagementAPI
	logger *slog.Logger
}

func NewManagementHandler(store ManagementAPI, logger *slog.Logger) *ManagementHandler {
	if logger == nil {
		logger = slog.Default()
	}
	return &ManagementHandler{store: store, logger: logger}
}

func (h *ManagementHandler) Ready(w http.ResponseWriter, r *http.Request) {
	if h.store == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "not_ready", "database readiness check is unavailable")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := h.store.Ready(ctx); err != nil {
		h.logger.Warn("readiness check failed", "error", err)
		writeAPIError(w, http.StatusServiceUnavailable, "not_ready", "database is unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (h *ManagementHandler) GetEvent(w http.ResponseWriter, r *http.Request) {
	appID, ok := authenticatedApplicationID(r.Context())
	if !ok {
		writeAPIError(w, http.StatusUnauthorized, "unauthorized", "valid API key required")
		return
	}
	if !validResourceID(chi.URLParam(r, "id")) {
		writeAPIError(w, http.StatusBadRequest, "invalid_id", "event ID must be a UUID")
		return
	}
	event, err := h.store.GetEventForApplication(r.Context(), appID, chi.URLParam(r, "id"))
	if err != nil {
		h.writeStoreError(w, "event", err)
		return
	}
	var processedAt *time.Time
	if event.ProcessedAt.Valid {
		value := event.ProcessedAt.Time
		processedAt = &value
	}
	writeJSON(w, http.StatusOK, eventResponse{
		ID: event.ID.String(), EventType: event.EventType, Status: event.Status,
		Data: json.RawMessage(event.Payload), CreatedAt: event.CreatedAt.Time,
		ProcessedAt: processedAt,
	})
}

type eventResponse struct {
	ID          string          `json:"id"`
	EventType   string          `json:"event_type"`
	Status      string          `json:"status"`
	Data        json.RawMessage `json:"data"`
	CreatedAt   time.Time       `json:"created_at"`
	ProcessedAt *time.Time      `json:"processed_at,omitempty"`
}

type createTemplateRequest struct {
	EventType string  `json:"event_type"`
	Channel   string  `json:"channel"`
	Subject   *string `json:"subject,omitempty"`
	Body      string  `json:"body"`
}

type patchTemplateRequest struct {
	EventType *string `json:"event_type,omitempty"`
	Channel   *string `json:"channel,omitempty"`
	Subject   *string `json:"subject,omitempty"`
	Body      *string `json:"body,omitempty"`
	IsActive  *bool   `json:"is_active,omitempty"`
}

func (h *ManagementHandler) ListTemplates(w http.ResponseWriter, r *http.Request) {
	appID, ok := authenticatedApplicationID(r.Context())
	if !ok {
		writeAPIError(w, http.StatusUnauthorized, "unauthorized", "valid API key required")
		return
	}
	eventType := strings.TrimSpace(r.URL.Query().Get("event_type"))
	if eventType != "" && !validManagedEventType(eventType) {
		writeAPIError(w, http.StatusBadRequest, "invalid_event_type", "event_type must be lowercase dot-separated words")
		return
	}
	var active *bool
	if raw := r.URL.Query().Get("is_active"); raw != "" {
		value, err := strconv.ParseBool(raw)
		if err != nil {
			writeAPIError(w, http.StatusBadRequest, "invalid_is_active", "is_active must be true or false")
			return
		}
		active = &value
	}
	templates, err := h.store.ListManagedTemplates(r.Context(), appID, eventType, active)
	if err != nil {
		h.writeStoreError(w, "templates", err)
		return
	}
	response := make([]templateResponse, 0, len(templates))
	for _, template := range templates {
		response = append(response, toTemplateResponse(template))
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": response})
}

func (h *ManagementHandler) CreateTemplate(w http.ResponseWriter, r *http.Request) {
	appID, ok := authenticatedApplicationID(r.Context())
	if !ok {
		writeAPIError(w, http.StatusUnauthorized, "unauthorized", "valid API key required")
		return
	}
	var request createTemplateRequest
	if !decodeManagementJSON(w, r, &request) {
		return
	}
	request.EventType = strings.TrimSpace(request.EventType)
	if err := validateTemplate(request.EventType, request.Channel, request.Subject, request.Body); err != nil {
		writeAPIError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	subject := pgtype.Text{}
	if request.Subject != nil && *request.Subject != "" {
		subject = pgtype.Text{String: *request.Subject, Valid: true}
	}
	template, err := h.store.CreateManagedTemplate(r.Context(), appID, request.EventType, request.Channel, subject, request.Body)
	if err != nil {
		h.writeStoreError(w, "template", err)
		return
	}
	writeJSON(w, http.StatusCreated, toTemplateResponse(template))
}

func (h *ManagementHandler) GetTemplate(w http.ResponseWriter, r *http.Request) {
	appID, ok := authenticatedApplicationID(r.Context())
	if !ok {
		writeAPIError(w, http.StatusUnauthorized, "unauthorized", "valid API key required")
		return
	}
	if !validResourceID(chi.URLParam(r, "id")) {
		writeAPIError(w, http.StatusBadRequest, "invalid_id", "template ID must be a UUID")
		return
	}
	template, err := h.store.GetManagedTemplate(r.Context(), appID, chi.URLParam(r, "id"))
	if err != nil {
		h.writeStoreError(w, "template", err)
		return
	}
	writeJSON(w, http.StatusOK, toTemplateResponse(template))
}

func (h *ManagementHandler) PatchTemplate(w http.ResponseWriter, r *http.Request) {
	appID, ok := authenticatedApplicationID(r.Context())
	if !ok {
		writeAPIError(w, http.StatusUnauthorized, "unauthorized", "valid API key required")
		return
	}
	if !validResourceID(chi.URLParam(r, "id")) {
		writeAPIError(w, http.StatusBadRequest, "invalid_id", "template ID must be a UUID")
		return
	}
	var request patchTemplateRequest
	if !decodeManagementJSON(w, r, &request) {
		return
	}
	if request.EventType == nil && request.Channel == nil && request.Subject == nil && request.Body == nil && request.IsActive == nil {
		writeAPIError(w, http.StatusBadRequest, "empty_patch", "at least one template field must be provided")
		return
	}
	current, err := h.store.GetManagedTemplate(r.Context(), appID, chi.URLParam(r, "id"))
	if err != nil {
		h.writeStoreError(w, "template", err)
		return
	}
	eventType, channel, body := current.EventType, current.Channel, current.Body
	subject := optionalText(current.Subject)
	if request.EventType != nil {
		eventType = strings.TrimSpace(*request.EventType)
	}
	if request.Channel != nil {
		channel = *request.Channel
	}
	if request.Subject != nil {
		subject = request.Subject
	}
	if request.Body != nil {
		body = *request.Body
	}
	if err := validateTemplate(eventType, channel, subject, body); err != nil {
		writeAPIError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	update := database.ManagedTemplateUpdate{
		EventType: request.EventType,
		Channel:   request.Channel,
		Subject:   requestSubject(request.Subject),
		Body:      request.Body,
		IsActive:  request.IsActive,
	}
	if update.EventType != nil {
		value := strings.TrimSpace(*update.EventType)
		update.EventType = &value
	}
	template, err := h.store.UpdateManagedTemplate(r.Context(), appID, chi.URLParam(r, "id"), update)
	if err != nil {
		h.writeStoreError(w, "template", err)
		return
	}
	writeJSON(w, http.StatusOK, toTemplateResponse(template))
}

func (h *ManagementHandler) DeleteTemplate(w http.ResponseWriter, r *http.Request) {
	appID, ok := authenticatedApplicationID(r.Context())
	if !ok {
		writeAPIError(w, http.StatusUnauthorized, "unauthorized", "valid API key required")
		return
	}
	if !validResourceID(chi.URLParam(r, "id")) {
		writeAPIError(w, http.StatusBadRequest, "invalid_id", "template ID must be a UUID")
		return
	}
	if _, err := h.store.DeactivateManagedTemplate(r.Context(), appID, chi.URLParam(r, "id")); err != nil {
		h.writeStoreError(w, "template", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type templateResponse struct {
	ID        string    `json:"id"`
	EventType string    `json:"event_type"`
	Channel   string    `json:"channel"`
	Subject   *string   `json:"subject,omitempty"`
	Body      string    `json:"body"`
	IsActive  bool      `json:"is_active"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

func toTemplateResponse(template sqlc.Template) templateResponse {
	return templateResponse{
		ID: template.ID.String(), EventType: template.EventType, Channel: template.Channel,
		Subject: optionalText(template.Subject), Body: template.Body, IsActive: template.IsActive,
		CreatedAt: template.CreatedAt.Time, UpdatedAt: template.UpdatedAt.Time,
	}
}

func (h *ManagementHandler) ListNotifications(w http.ResponseWriter, r *http.Request) {
	appID, ok := authenticatedApplicationID(r.Context())
	if !ok {
		writeAPIError(w, http.StatusUnauthorized, "unauthorized", "valid API key required")
		return
	}
	externalUserID, ok := requiredExternalUserID(w, r)
	if !ok {
		return
	}
	limit, offset, ok := parsePagination(w, r)
	if !ok {
		return
	}
	channel := strings.TrimSpace(r.URL.Query().Get("channel"))
	if channel != "" && !validChannel(channel) {
		writeAPIError(w, http.StatusBadRequest, "invalid_channel", "channel must be email, sms, or inapp")
		return
	}
	status := strings.TrimSpace(r.URL.Query().Get("status"))
	if status != "" && !validNotificationStatus(status) {
		writeAPIError(w, http.StatusBadRequest, "invalid_status", "status must be pending, processing, delivered, or failed")
		return
	}
	recipient, err := h.store.ResolveManagedRecipient(r.Context(), appID, externalUserID)
	if err != nil {
		h.writeStoreError(w, "recipient", err)
		return
	}
	notifications, total, err := h.store.ListManagedNotifications(r.Context(), appID, recipient.ID, channel, status, int32(limit), int32(offset))
	if err != nil {
		h.writeStoreError(w, "notifications", err)
		return
	}
	items := make([]notificationResponse, 0, len(notifications))
	for _, notification := range notifications {
		items = append(items, toNotificationResponse(notification))
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"data": items,
		"pagination": map[string]int64{
			"limit": int64(limit), "offset": int64(offset), "total": total,
		},
	})
}

func (h *ManagementHandler) GetNotification(w http.ResponseWriter, r *http.Request) {
	appID, recipientID, ok := h.notificationScope(w, r)
	if !ok {
		return
	}
	if !validResourceID(chi.URLParam(r, "id")) {
		writeAPIError(w, http.StatusBadRequest, "invalid_id", "notification ID must be a UUID")
		return
	}
	notification, err := h.store.GetManagedNotification(r.Context(), appID, recipientID, chi.URLParam(r, "id"))
	if err != nil {
		h.writeStoreError(w, "notification", err)
		return
	}
	writeJSON(w, http.StatusOK, toNotificationResponse(notification))
}

func (h *ManagementHandler) MarkNotificationRead(w http.ResponseWriter, r *http.Request) {
	appID, recipientID, ok := h.notificationScope(w, r)
	if !ok {
		return
	}
	if !validResourceID(chi.URLParam(r, "id")) {
		writeAPIError(w, http.StatusBadRequest, "invalid_id", "notification ID must be a UUID")
		return
	}
	notification, err := h.store.MarkManagedNotificationRead(r.Context(), appID, recipientID, chi.URLParam(r, "id"))
	if err != nil {
		h.writeStoreError(w, "notification", err)
		return
	}
	writeJSON(w, http.StatusOK, toNotificationResponse(notification))
}

func (h *ManagementHandler) RetryNotification(w http.ResponseWriter, r *http.Request) {
	appID, recipientID, ok := h.notificationScope(w, r)
	if !ok {
		return
	}
	if !validResourceID(chi.URLParam(r, "id")) {
		writeAPIError(w, http.StatusBadRequest, "invalid_id", "notification ID must be a UUID")
		return
	}
	notification, err := h.store.RetryManagedNotification(r.Context(), appID, recipientID, chi.URLParam(r, "id"))
	if err != nil {
		if errors.Is(err, database.ErrManagedNotificationNotRetryable) {
			writeAPIError(w, http.StatusConflict, "notification_not_retryable", "only failed email or SMS notifications can be retried")
			return
		}
		h.writeStoreError(w, "notification", err)
		return
	}
	writeJSON(w, http.StatusAccepted, toNotificationResponse(notification))
}

type notificationResponse struct {
	ID        string     `json:"id"`
	EventID   string     `json:"event_id"`
	Channel   string     `json:"channel"`
	Status    string     `json:"status"`
	Subject   *string    `json:"subject,omitempty"`
	Body      string     `json:"body"`
	ReadAt    *time.Time `json:"read_at,omitempty"`
	CreatedAt time.Time  `json:"created_at"`
	UpdatedAt time.Time  `json:"updated_at"`
}

func toNotificationResponse(notification sqlc.Notification) notificationResponse {
	var readAt *time.Time
	if notification.ReadAt.Valid {
		value := notification.ReadAt.Time
		readAt = &value
	}
	return notificationResponse{
		ID: notification.ID.String(), EventID: notification.EventID.String(),
		Channel: notification.Channel, Status: notification.Status,
		Subject: optionalText(notification.RenderedSubject), Body: notification.RenderedBody,
		ReadAt: readAt, CreatedAt: notification.CreatedAt.Time, UpdatedAt: notification.UpdatedAt.Time,
	}
}

func (h *ManagementHandler) notificationScope(w http.ResponseWriter, r *http.Request) (pgtype.UUID, pgtype.UUID, bool) {
	appID, ok := authenticatedApplicationID(r.Context())
	if !ok {
		writeAPIError(w, http.StatusUnauthorized, "unauthorized", "valid API key required")
		return pgtype.UUID{}, pgtype.UUID{}, false
	}
	externalUserID, ok := requiredExternalUserID(w, r)
	if !ok {
		return pgtype.UUID{}, pgtype.UUID{}, false
	}
	recipient, err := h.store.ResolveManagedRecipient(r.Context(), appID, externalUserID)
	if err != nil {
		h.writeStoreError(w, "recipient", err)
		return pgtype.UUID{}, pgtype.UUID{}, false
	}
	return appID, recipient.ID, true
}

func (h *ManagementHandler) writeStoreError(w http.ResponseWriter, resource string, err error) {
	var postgresError *pgconn.PgError
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		writeAPIError(w, http.StatusNotFound, "not_found", resource+" not found")
	case errors.Is(err, database.ErrManagedNotificationNotRetryable):
		writeAPIError(w, http.StatusConflict, "notification_not_retryable", "notification cannot be retried")
	case errors.As(err, &postgresError) && postgresError.Code == "23505":
		writeAPIError(w, http.StatusConflict, "resource_conflict", "a resource with these fields already exists")
	default:
		h.logger.Error("management request failed", "resource", resource, "error", err)
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "request could not be completed")
	}
}

func decodeManagementJSON(w http.ResponseWriter, r *http.Request, destination any) bool {
	if mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mediaType != "application/json" {
		writeAPIError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json")
		return false
	}
	defer r.Body.Close()
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxManagementRequestBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeAPIError(w, http.StatusRequestEntityTooLarge, "request_too_large", "request body exceeds the 128 KiB limit")
		} else {
			writeAPIError(w, http.StatusBadRequest, "invalid_json", "request body must be valid JSON")
		}
		return false
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		writeAPIError(w, http.StatusBadRequest, "invalid_json", "request body must contain exactly one JSON value")
		return false
	}
	return true
}

func validateTemplate(eventType, channel string, subject *string, body string) error {
	if !validManagedEventType(eventType) {
		return fmt.Errorf("event_type must be lowercase dot-separated words, up to 128 characters")
	}
	if !validChannel(channel) {
		return fmt.Errorf("channel must be email, sms, or inapp")
	}
	if strings.TrimSpace(body) == "" || len(body) > maxTemplateBodyBytes {
		return fmt.Errorf("body must contain 1 to 65536 bytes")
	}
	if subject != nil && (len(*subject) > 998 || strings.ContainsAny(*subject, "\r\n")) {
		return fmt.Errorf("subject must be at most 998 characters and contain no line breaks")
	}
	return nil
}

func validManagedEventType(eventType string) bool {
	return len(eventType) <= 128 && managedEventTypePattern.MatchString(eventType)
}

func validChannel(channel string) bool {
	return channel == "email" || channel == "sms" || channel == "inapp"
}

func validNotificationStatus(status string) bool {
	switch status {
	case "pending", "processing", "delivered", "failed":
		return true
	default:
		return false
	}
}

func validResourceID(value string) bool {
	var id pgtype.UUID
	return id.Scan(value) == nil
}

func optionalText(value pgtype.Text) *string {
	if !value.Valid {
		return nil
	}
	result := value.String
	return &result
}

func requestSubject(value *string) *pgtype.Text {
	if value == nil {
		return nil
	}
	result := pgtype.Text{String: *value, Valid: *value != ""}
	return &result
}

func requiredExternalUserID(w http.ResponseWriter, r *http.Request) (string, bool) {
	value := strings.TrimSpace(r.URL.Query().Get("external_user_id"))
	if value == "" || len(value) > 255 {
		writeAPIError(w, http.StatusBadRequest, "invalid_external_user_id", "external_user_id query parameter is required and must be at most 255 characters")
		return "", false
	}
	return value, true
}

func parsePagination(w http.ResponseWriter, r *http.Request) (int, int, bool) {
	limit := defaultPageLimit
	offset := 0
	var err error
	if raw := r.URL.Query().Get("limit"); raw != "" {
		limit, err = strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > maxPageLimit {
			writeAPIError(w, http.StatusBadRequest, "invalid_pagination", "limit must be between 1 and 100")
			return 0, 0, false
		}
	}
	if raw := r.URL.Query().Get("offset"); raw != "" {
		offset, err = strconv.Atoi(raw)
		if err != nil || offset < 0 || int64(offset) > int64(^uint32(0)>>1) {
			writeAPIError(w, http.StatusBadRequest, "invalid_pagination", "offset must be a non-negative 32-bit integer")
			return 0, 0, false
		}
	}
	return limit, offset, true
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
