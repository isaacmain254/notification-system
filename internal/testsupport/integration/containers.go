//go:build integration

package integration

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"runtime"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	postgresImage       = "postgres:16-alpine"
	rabbitMQImage       = "rabbitmq:4-management-alpine"
	testDatabase        = "notification_test"
	testDatabaseUser    = "notification"
	testDatabasePass    = "notification-test-password"
	testRabbitMQUser    = "notification"
	testRabbitMQPass    = "notification-test-password"
	containerStartLimit = 90 * time.Second
)

// StartPostgres launches an isolated PostgreSQL container and applies project migrations.
func StartPostgres(ctx context.Context) (string, func(context.Context) error, error) {
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: postgresImage,
			Env: map[string]string{
				"POSTGRES_DB":       testDatabase,
				"POSTGRES_USER":     testDatabaseUser,
				"POSTGRES_PASSWORD": testDatabasePass,
			},
			ExposedPorts: []string{"5432/tcp"},
			WaitingFor: wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(containerStartLimit),
		},
		Started: true,
	})
	if err != nil {
		return "", nil, fmt.Errorf("start PostgreSQL test container: %w", err)
	}
	stop := func(stopCtx context.Context) error { return container.Terminate(stopCtx) }

	host, err := container.Host(ctx)
	if err != nil {
		_ = stop(context.Background())
		return "", nil, fmt.Errorf("get PostgreSQL container host: %w", err)
	}
	port, err := container.MappedPort(ctx, "5432/tcp")
	if err != nil {
		_ = stop(context.Background())
		return "", nil, fmt.Errorf("get PostgreSQL mapped port: %w", err)
	}
	dsn := (&url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(testDatabaseUser, testDatabasePass),
		Host:   net.JoinHostPort(host, port.Port()),
		Path:   "/" + testDatabase,
		RawQuery: url.Values{
			"sslmode": []string{"disable"},
		}.Encode(),
	}).String()
	migrator, err := migrate.New(migrationURL(), dsn)
	if err != nil {
		_ = stop(context.Background())
		return "", nil, fmt.Errorf("create migration runner: %w", err)
	}
	if err := migrator.Up(); err != nil && err != migrate.ErrNoChange {
		_, _ = migrator.Close()
		_ = stop(context.Background())
		return "", nil, fmt.Errorf("apply test database migrations: %w", err)
	}
	if _, err := migrator.Close(); err != nil {
		_ = stop(context.Background())
		return "", nil, fmt.Errorf("close migration runner: %w", err)
	}
	return dsn, stop, nil
}

// StartRabbitMQ launches an isolated RabbitMQ container for broker integration tests.
func StartRabbitMQ(ctx context.Context) (string, func(context.Context) error, error) {
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: rabbitMQImage,
			Env: map[string]string{
				"RABBITMQ_DEFAULT_USER": testRabbitMQUser,
				"RABBITMQ_DEFAULT_PASS": testRabbitMQPass,
			},
			ExposedPorts: []string{"5672/tcp"},
			WaitingFor:   wait.ForListeningPort("5672/tcp").WithStartupTimeout(containerStartLimit),
		},
		Started: true,
	})
	if err != nil {
		return "", nil, fmt.Errorf("start RabbitMQ test container: %w", err)
	}
	stop := func(stopCtx context.Context) error { return container.Terminate(stopCtx) }
	host, err := container.Host(ctx)
	if err != nil {
		_ = stop(context.Background())
		return "", nil, fmt.Errorf("get RabbitMQ container host: %w", err)
	}
	port, err := container.MappedPort(ctx, "5672/tcp")
	if err != nil {
		_ = stop(context.Background())
		return "", nil, fmt.Errorf("get RabbitMQ mapped port: %w", err)
	}
	endpoint := (&url.URL{
		Scheme: "amqp",
		User:   url.UserPassword(testRabbitMQUser, testRabbitMQPass),
		Host:   net.JoinHostPort(host, port.Port()),
		Path:   "/",
	}).String()
	return endpoint, stop, nil
}

func migrationURL() string {
	_, currentFile, _, _ := runtime.Caller(0)
	root := filepath.Clean(filepath.Join(filepath.Dir(currentFile), "..", "..", ".."))
	return (&url.URL{Scheme: "file", Path: filepath.ToSlash(filepath.Join(root, "db", "migrations"))}).String()
}
