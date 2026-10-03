.PHONY: build test check
build:
	mkdir -p bin
	go build -buildvcs=false -trimpath -ldflags='-s -w' -o bin/lightweight-mb ./cmd/lightweight-mb
test:
	go test ./...
check:
	go vet ./...
