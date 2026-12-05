package config

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

type ServiceConfig struct {
	Name        string
	Environment string
	Port        string
}

type DatabaseConfig struct {
	Host            string
	Port            int
	Name            string
	User            string
	Password        string
	SSLMode         string
	MaxConns        int32
	MinConns        int32
	MaxConnIdleTime int32 // minutes
	MaxConnLifeTime int32 // minutes
}

type RabbitmqConfig struct {
	Host                string
	Port                int
	User                string
	Password            string
	Prefetch            int
	BatchSize           int
	DeliveryRetryDelays []time.Duration
	MaxDeliveryAttempts int
}

type SMTPConfig struct {
	Host     string
	Port     int
	Username string
	Password string
	From     string
	TLSMode  string
}

type MetricsConfig struct {
	APIAddress    string
	WorkerAddress string
}

type Config struct {
	Service                ServiceConfig
	Database               DatabaseConfig
	Rabbitmq               RabbitmqConfig
	SMTP                   SMTPConfig
	Metrics                MetricsConfig
	ProviderTimeoutSeconds int
}

func LoadConfig() (*Config, error) {
	dbPort, err := getEnvInt("DB_PORT", DefaultDBPort)
	if err != nil {
		return nil, err
	}
	maxConns, err := getEnvInt32("DB_MAX_CONNS", DefaultDBMaxConns)
	if err != nil {
		return nil, err
	}
	minConns, err := getEnvInt32("DB_MIN_CONNS", DefaultDBMinConns)
	if err != nil {
		return nil, err
	}
	idleMinutes, err := getEnvInt32("DB_MAX_CONN_IDLE_TIME", DefaultDBMaxConnIdleTime)
	if err != nil {
		return nil, err
	}
	lifetimeMinutes, err := getEnvInt32("DB_MAX_CONN_LIFETIME", DefaultDBMaxConnLifeTime)
	if err != nil {
		return nil, err
	}

	rabbitmqPort, err := getEnvInt("RABBITMQ_PORT", DefaultRabbitmqPort)
	if err != nil {
		return nil, err
	}
	rabbitmqPrefetch, err := getEnvInt("RABBITMQ_PREFETCH", DefaultRabbitmqPrefetch)
	if err != nil {
		return nil, err
	}
	outboxBatchSize, err := getEnvInt("OUTBOX_BATCH_SIZE", DefaultOutboxBatchSize)
	if err != nil {
		return nil, err
	}
	smtpPort, err := getEnvInt("SMTP_PORT", DefaultSMTPPort)
	if err != nil {
		return nil, err
	}
	providerTimeout, err := getEnvInt("PROVIDER_TIMEOUT_SECONDS", DefaultProviderTimeoutSeconds)
	if err != nil {
		return nil, err
	}
	metrics := MetricsConfig{
		APIAddress:    getEnv("API_METRICS_ADDR", DefaultAPIMetricsAddr),
		WorkerAddress: getEnv("WORKER_METRICS_ADDR", DefaultWorkerMetricsAddr),
	}
	maxDeliveryAttempts, err := getEnvInt("DELIVERY_MAX_ATTEMPTS", DefaultDeliveryMaxAttempts)
	if err != nil {
		return nil, err
	}
	deliveryRetryDelays, err := parseDurations(getEnv("DELIVERY_RETRY_DELAYS", DefaultDeliveryRetryDelays))
	if err != nil {
		return nil, err
	}

	cfg := &Config{
		Service: ServiceConfig{
			Name:        getEnv("SERVICE_NAME", DefaultServiceName),
			Environment: getEnv("SERVICE_ENVIRONMENT", DefaultServiceEnvironment),
			Port:        getEnv("SERVICE_PORT", DefaultServicePort),
		},
		Database: DatabaseConfig{
			Host:            getEnv("DB_HOST", DefaultDBHost),
			Port:            dbPort,
			Name:            getEnv("DB_NAME", DefaultDBName),
			User:            getEnv("DB_USER", DefaultDBUser),
			Password:        getEnv("DB_PASSWORD", DefaultDBPassword),
			SSLMode:         getEnv("DB_SSL_MODE", DefaultDBSSLMode),
			MaxConns:        maxConns,
			MinConns:        minConns,
			MaxConnIdleTime: idleMinutes,
			MaxConnLifeTime: lifetimeMinutes,
		},

		Rabbitmq: RabbitmqConfig{
			Host:                getEnv("RABBITMQ_HOST", DefaultRabbitmqHost),
			Port:                rabbitmqPort,
			User:                getEnv("RABBITMQ_USER", DefaultRabbitmqUser),
			Password:            getEnv("RABBITMQ_PASSWORD", DefaultRabbitmqPassword),
			Prefetch:            rabbitmqPrefetch,
			BatchSize:           outboxBatchSize,
			DeliveryRetryDelays: deliveryRetryDelays,
			MaxDeliveryAttempts: maxDeliveryAttempts,
		},
		SMTP: SMTPConfig{
			Host: getEnv("SMTP_HOST", DefaultSMTPHost), Port: smtpPort,
			Username: getEnv("SMTP_USERNAME", ""), Password: getEnv("SMTP_PASSWORD", ""),
			From: getEnv("SMTP_FROM", DefaultSMTPFrom), TLSMode: getEnv("SMTP_TLS_MODE", DefaultSMTPTLSMode),
		},
		Metrics:                metrics,
		ProviderTimeoutSeconds: providerTimeout,
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (c *Config) Validate() error {
	if c == nil {
		return fmt.Errorf("configuration is nil")
	}
	if c.Service.Name == "" || c.Service.Environment == "" {
		return fmt.Errorf("SERVICE_NAME and SERVICE_ENVIRONMENT must not be empty")
	}
	servicePort, err := strconv.Atoi(c.Service.Port)
	if err != nil || servicePort < 1 || servicePort > 65535 {
		return fmt.Errorf("SERVICE_PORT must be a number between 1 and 65535; got %q", c.Service.Port)
	}
	db := c.Database
	if db.Host == "" || db.Name == "" || db.User == "" || db.Password == "" {
		return fmt.Errorf("DB_HOST, DB_NAME, DB_USER, and DB_PASSWORD must not be empty")
	}
	if db.Port < 1 || db.Port > 65535 {
		return fmt.Errorf("DB_PORT must be between 1 and 65535; got %d", db.Port)
	}
	if db.SSLMode == "" {
		return fmt.Errorf("DB_SSL_MODE must not be empty")
	}
	if db.MaxConns < 1 || db.MinConns < 0 || db.MinConns > db.MaxConns {
		return fmt.Errorf("database pool limits must satisfy 0 <= DB_MIN_CONNS <= DB_MAX_CONNS")
	}
	if db.MaxConnIdleTime < 1 || db.MaxConnLifeTime < 1 {
		return fmt.Errorf("DB_MAX_CONN_IDLE_TIME and DB_MAX_CONN_LIFETIME must be positive minutes")
	}
	if c.Rabbitmq.Host == "" || c.Rabbitmq.User == "" || c.Rabbitmq.Password == "" {
		return fmt.Errorf("RABBITMQ_HOST, RABBITMQ_USER, and RABBITMQ_PASSWORD must not be empty")
	}
	if c.Rabbitmq.Port < 1 || c.Rabbitmq.Port > 65535 {
		return fmt.Errorf("RABBITMQ_PORT must be between 1 and 65535; got %d", c.Rabbitmq.Port)
	}
	if c.Rabbitmq.Prefetch < 1 || c.Rabbitmq.BatchSize < 1 {
		return fmt.Errorf("RABBITMQ_PREFETCH and OUTBOX_BATCH_SIZE must be positive")
	}
	if c.Rabbitmq.MaxDeliveryAttempts < 1 || c.Rabbitmq.MaxDeliveryAttempts > 20 {
		return fmt.Errorf("DELIVERY_MAX_ATTEMPTS must be between 1 and 20")
	}
	if len(c.Rabbitmq.DeliveryRetryDelays) != c.Rabbitmq.MaxDeliveryAttempts-1 {
		return fmt.Errorf("DELIVERY_RETRY_DELAYS must contain DELIVERY_MAX_ATTEMPTS - 1 durations")
	}
	for i, delay := range c.Rabbitmq.DeliveryRetryDelays {
		if delay < time.Millisecond {
			return fmt.Errorf("DELIVERY_RETRY_DELAYS values must be at least 1ms")
		}
		if i > 0 && delay <= c.Rabbitmq.DeliveryRetryDelays[i-1] {
			return fmt.Errorf("DELIVERY_RETRY_DELAYS must be strictly increasing")
		}
		if delay > 24*time.Hour {
			return fmt.Errorf("DELIVERY_RETRY_DELAYS values must not exceed 24h")
		}
	}
	if c.SMTP.Host == "" || c.SMTP.From == "" {
		return fmt.Errorf("SMTP_HOST and SMTP_FROM must not be empty")
	}
	if c.SMTP.Port < 1 || c.SMTP.Port > 65535 {
		return fmt.Errorf("SMTP_PORT must be between 1 and 65535; got %d", c.SMTP.Port)
	}
	if c.SMTP.TLSMode != "none" && c.SMTP.TLSMode != "starttls" && c.SMTP.TLSMode != "implicit" {
		return fmt.Errorf("SMTP_TLS_MODE must be none, starttls, or implicit")
	}
	if (c.SMTP.Username == "") != (c.SMTP.Password == "") {
		return fmt.Errorf("SMTP_USERNAME and SMTP_PASSWORD must be configured together")
	}
	if c.SMTP.TLSMode == "none" && c.SMTP.Username != "" {
		return fmt.Errorf("SMTP credentials require SMTP_TLS_MODE=starttls or implicit")
	}
	if c.ProviderTimeoutSeconds < 1 || c.ProviderTimeoutSeconds > 300 {
		return fmt.Errorf("PROVIDER_TIMEOUT_SECONDS must be between 1 and 300")
	}
	if err := validateListenAddress("API_METRICS_ADDR", c.Metrics.APIAddress); err != nil {
		return err
	}
	if err := validateListenAddress("WORKER_METRICS_ADDR", c.Metrics.WorkerAddress); err != nil {
		return err
	}
	return nil
}

func validateListenAddress(name, value string) error {
	_, portText, err := net.SplitHostPort(value)
	if err != nil {
		return fmt.Errorf("%s must be a host:port address: %w", name, err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("%s port must be between 1 and 65535", name)
	}
	return nil
}

func parseDurations(value string) ([]time.Duration, error) {
	if strings.TrimSpace(value) == "" {
		return []time.Duration{}, nil
	}
	parts := strings.Split(value, ",")
	durations := make([]time.Duration, 0, len(parts))
	for _, part := range parts {
		duration, err := time.ParseDuration(strings.TrimSpace(part))
		if err != nil {
			return nil, fmt.Errorf("DELIVERY_RETRY_DELAYS contains invalid duration %q: %w", part, err)
		}
		durations = append(durations, duration)
	}
	return durations, nil
}
