.PHONY: build test race vet run clean

build:
	go build ./...

test:
	go test ./... -count=1

race:
	go test ./... -race -count=1

vet:
	go vet ./...

run:
	go run ./cmd/crawler -url https://go.dev -depth 2 -workers 16 -rps 20 -same-domain

clean:
	go clean ./...
