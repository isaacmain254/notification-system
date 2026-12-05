package http

import (
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

func NewRouter(lookup ApplicationKeyLookup, eventService EventSubmitter, logger *slog.Logger, management ...ManagementAPI) http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.Logger)

	var managementStore ManagementAPI
	if len(management) > 0 {
		managementStore = management[0]
	}
	managementHandler := NewManagementHandler(managementStore, logger)
	r.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	r.Get("/ready", managementHandler.Ready)
	r.Route("/api/v1", func(api chi.Router) {
		api.Use(ApplicationAuth(lookup, logger))
		api.Post("/events", NewEventHandler(eventService, logger).ServeHTTP)
		if managementStore == nil {
			return
		}
		api.Get("/events/{id}", managementHandler.GetEvent)
		api.Post("/templates", managementHandler.CreateTemplate)
		api.Get("/templates", managementHandler.ListTemplates)
		api.Get("/templates/{id}", managementHandler.GetTemplate)
		api.Patch("/templates/{id}", managementHandler.PatchTemplate)
		api.Delete("/templates/{id}", managementHandler.DeleteTemplate)
		api.Get("/notifications", managementHandler.ListNotifications)
		api.Get("/notifications/{id}", managementHandler.GetNotification)
		api.Patch("/notifications/{id}/read", managementHandler.MarkNotificationRead)
		api.Post("/notifications/{id}/retry", managementHandler.RetryNotification)
	})

	return r
}
