.PHONY: build check

build:
	go build -o bin/tessera ./cmd/tessera

check:
	test -z "$$(gofmt -l .)"
	go mod verify
	go vet ./...
	go test -race ./...
	git diff --check
