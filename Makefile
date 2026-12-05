.PHONY: up down logs register-app sqlc test test-integration vet fmt

up:
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f api worker

register-app:
	@test -n "$(name)" || { echo "Usage: make register-app name=orders-service" >&2; exit 2; }
	docker compose run --rm --no-deps api /app/register-app -name "$(name)"

sqlc:
	docker compose --profile tools run --rm --no-deps --user "$$(id -u):$$(id -g)" sqlc generate -f sqlc.yml

test:
	go test ./...

test-integration:
	go test -tags=integration ./...

vet:
	go vet ./...

fmt:
	find cmd internal -type f -name '*.go' -exec gofmt -w {} +
