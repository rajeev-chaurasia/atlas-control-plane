#!/usr/bin/env bash
# Regenerates gen/ from proto/. CI runs this and fails on any diff, so the
# committed code always matches the schema.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$(go env GOPATH)/bin:$PATH"
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
rm -rf gen && mkdir -p gen
protoc -I proto --go_out=gen --go_opt=paths=source_relative \
  --go-grpc_out=gen --go-grpc_opt=paths=source_relative proto/atlas/v1/atlas.proto
