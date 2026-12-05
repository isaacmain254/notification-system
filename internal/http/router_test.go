package http

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealthReturnsOK(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	res := httptest.NewRecorder()
	NewRouter(nil, nil, slog.Default()).ServeHTTP(res, req)

	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", res.Code, http.StatusOK)
	}
}

func TestRequestLogsUseRouteTemplateAndOmitRawURLValues(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	router := NewRouter(nil, nil, logger)
	req := httptest.NewRequest(http.MethodGet, "/health?external_user_id=private-user-456&email=person@example.test", nil)
	req.Header.Set("X-API-Key", "secret-api-key")
	res := httptest.NewRecorder()
	router.ServeHTTP(res, req)
	output := logs.String()
	if !strings.Contains(output, `"request_id"`) || !strings.Contains(output, `"route":"/health"`) || !strings.Contains(output, `"status":200`) {
		t.Fatalf("request log is missing correlation/route/status fields: %s", output)
	}
	for _, privateValue := range []string{"private-user-456", "person@example.test", "secret-api-key"} {
		if strings.Contains(output, privateValue) {
			t.Errorf("request log contains sensitive value %q: %s", privateValue, output)
		}
	}
}
