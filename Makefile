.PHONY: test lint build demo simulate up down docker

test:
	go test -race -count=1 ./...

lint:
	gofmt -l . | tee /dev/stderr | (! read)
	go vet ./...

build:
	go build -o bin/ ./cmd/...

demo:
	go run ./cmd/demo

simulate:
	go run ./cmd/simulate

up:
	docker compose up --build

down:
	docker compose down

docker:
	docker build -t event-nudge-orchestrator .
