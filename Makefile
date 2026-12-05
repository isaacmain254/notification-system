.PHONY: db-up rabbitmq-up mailpit-up infra-up db-down run-api run-worker register-app migrate-up migrate-down sqlc test test-race test-integration vet fmt

db-up:
	docker compose up -d postgres

rabbitmq-up:
	docker compose up -d rabbitmq

mailpit-up:
	docker compose up -d mailpit

infra-up:
	docker compose up -d postgres rabbitmq mailpit

db-down:
	docker compose down

run-api:
	go run ./cmd/api

run-worker:
	go run ./cmd/worker

register-app:
	go run ./cmd/register-app -name "$(name)"

migrate-up:
	go run ./cmd/migrate

migrate-down:
	go run ./cmd/migrate down

sqlc:
	sqlc generate -f sqlc.yml

test:
	go test ./...

test-race:
	go test -race ./...

test-integration:
	go test -tags=integration ./internal/...

vet:
	go vet ./...

fmt:
	gofmt -w $$(go list -f '{{ join .GoFiles " " }}' ./...)
