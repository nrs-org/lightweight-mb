.PHONY: build compression test test-compression check
build:
	mkdir -p bin
	go build -buildvcs=false -trimpath -ldflags='-s -w' -o bin/lightweight-mb ./cmd/lightweight-mb
test:
	go test ./...
check:
	go vet ./...

compression:
	bash scripts/build-compression.sh
test-compression:
	LMB_ZSTD_EXTENSION=$(CURDIR)/bin/lmb_zstd.so go test ./...
