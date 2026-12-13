.PHONY: build check proto

build:
	go build -o bin/tessera ./cmd/tessera

check:
	test -z "$$(gofmt -l .)"
	go mod verify
	go vet ./...
	go test -race ./...
	git diff --check

proto:
	protoc --proto_path=. \
		--plugin=protoc-gen-go="$$(go tool -n protoc-gen-go)" \
		--plugin=protoc-gen-go-grpc="$$(go tool -n protoc-gen-go-grpc)" \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		api/v1/tessera.proto
