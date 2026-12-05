package config

const (
	// Service
	DefaultServiceName        = "notification-system"
	DefaultServiceEnvironment = "development"
	DefaultServicePort        = "5000"
	// Database
	DefaultDBHost            = "localhost"
	DefaultDBPort            = 5432
	DefaultDBName            = "notification-system"
	DefaultDBUser            = "postgres"
	DefaultDBPassword        = "password"
	DefaultDBSSLMode         = "disable"
	DefaultDBMaxConns        = 25
	DefaultDBMinConns        = 2
	DefaultDBMaxConnIdleTime = 5
	DefaultDBMaxConnLifeTime = 30
	// Rabbitmq
	DefaultRabbitmqHost           = "localhost"
	DefaultRabbitmqPort           = 5672
	DefaultRabbitmqUser           = "notification"
	DefaultRabbitmqPassword       = "notification-dev-password"
	DefaultRabbitmqPrefetch       = 10
	DefaultOutboxBatchSize        = 50
	DefaultDeliveryMaxAttempts    = 5
	DefaultDeliveryRetryDelays    = "5s,30s,2m,5m"
	DefaultSMTPHost               = "localhost"
	DefaultSMTPPort               = 1025
	DefaultSMTPFrom               = "notifications@localhost"
	DefaultSMTPTLSMode            = "none"
	DefaultProviderTimeoutSeconds = 15
	DefaultAPIMetricsAddr         = "127.0.0.1:9090"
	DefaultWorkerMetricsAddr      = "127.0.0.1:9091"
)
