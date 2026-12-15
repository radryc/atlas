.PHONY: build test proto tidy clean

build:
	go build -o bin/atlasctl ./cmd/atlasctl

test:
	go test ./...

proto:
	protoc -I . \
		--go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		pkg/proto/atlas/v1/control.proto

tidy:
	go mod tidy

clean:
	rm -rf bin
