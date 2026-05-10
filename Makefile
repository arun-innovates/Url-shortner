.PHONY: up down logs build tidy test smoke clean

up:
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

build:
	go build ./...

tidy:
	go mod tidy

test:
	go test ./...

# Quick end-to-end check: shorten a URL, then follow the redirect.
smoke:
	@code=$$(curl -s -X POST http://localhost:8080/api/shorten \
	    -H 'Content-Type: application/json' \
	    -d '{"long_url":"https://example.com/some/long/path"}' \
	    | sed -n 's/.*"short_code":"\([^"]*\)".*/\1/p'); \
	echo "shorten -> $$code"; \
	curl -is "http://localhost:8080/$$code" | head -n 5

clean:
	docker compose down -v
