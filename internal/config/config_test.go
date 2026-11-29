package config

import "testing"

func TestLoadConfigReadsEnvironment(t *testing.T) {
	t.Setenv("SERVICE_NAME", "test-service")
	t.Setenv("SERVICE_ENVIRONMENT", "test")
	t.Setenv("SERVICE_PORT", "8081")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig() error = %v", err)
	}
	if cfg.Service.Name != "test-service" || cfg.Service.Environment != "test" || cfg.Service.Port != "8081" {
		t.Fatalf("LoadConfig() = %+v, want environment values", cfg.Service)
	}
}

func TestLoadConfigRejectsInvalidPort(t *testing.T) {
	t.Setenv("SERVICE_NAME", "test-service")
	t.Setenv("SERVICE_ENVIRONMENT", "test")
	t.Setenv("SERVICE_PORT", "70000")

	if _, err := LoadConfig(); err == nil {
		t.Fatal("LoadConfig() error = nil, want invalid port error")
	}
}

func TestSMTPConfigDefaultsAndTLSValidation(t *testing.T) {
	for key, value := range map[string]string{
		"SMTP_HOST": "localhost", "SMTP_PORT": "1025", "SMTP_USERNAME": "", "SMTP_PASSWORD": "",
		"SMTP_FROM": "notifications@localhost", "SMTP_TLS_MODE": "none", "PROVIDER_TIMEOUT_SECONDS": "15",
	} {
		t.Setenv(key, value)
	}
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.SMTP.Host != "localhost" || cfg.SMTP.Port != 1025 || cfg.SMTP.TLSMode != "none" || cfg.ProviderTimeoutSeconds != 15 {
		t.Fatalf("SMTP config = %+v timeout=%d", cfg.SMTP, cfg.ProviderTimeoutSeconds)
	}
	t.Setenv("SMTP_USERNAME", "user")
	t.Setenv("SMTP_PASSWORD", "secret")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("credentials over plaintext SMTP accepted")
	}
	t.Setenv("SMTP_TLS_MODE", "starttls")
	if _, err := LoadConfig(); err != nil {
		t.Fatalf("STARTTLS configuration rejected: %v", err)
	}
}
