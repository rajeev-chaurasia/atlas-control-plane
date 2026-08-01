GO ?= go

.PHONY: build test race vet prose layers check

build:
	$(GO) build -o bin/ ./cmd/...

test:
	$(GO) test ./...

race:
	$(GO) test -race -count=1 ./...

vet:
	$(GO) vet ./...

prose:
	ruby script/check_prose.rb

layers:
	$(GO) run ./script/check_layers

check: vet prose layers race
