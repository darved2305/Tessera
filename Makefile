.PHONY: build check proto release

build:
	go build -o bin/tessera ./cmd/tessera

release:
	for target in darwin/arm64 linux/amd64 linux/arm64; do \
		CGO_ENABLED=0 GOOS=$${target%/*} GOARCH=$${target#*/} go build -trimpath -ldflags="-s -w" \
			-o "bin/release/tessera-$${target%/*}-$${target#*/}" ./cmd/tessera || exit 1; \
	done

check:
	test -z "$$(gofmt -l .)"
	! git grep -nE '(^|[[:space:]])//([^g]|g[^o])' -- '*.go' '*.proto' ':!*.pb.go'
	go mod verify
	go vet ./...
	go test -race -timeout 5m ./...
	git diff --check

proto:
	protoc --proto_path=. \
		--plugin=protoc-gen-go="$$(go tool -n protoc-gen-go)" \
		--plugin=protoc-gen-go-grpc="$$(go tool -n protoc-gen-go-grpc)" \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		api/v1/tessera.proto
