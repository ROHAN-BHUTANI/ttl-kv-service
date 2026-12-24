#!/bin/sh
# Same checks as CI: gofmt, vet, race tests. Run inside a Linux Go container
# when the host has no C compiler for -race:
#   docker run --rm -v "$PWD:/src" -w /src golang:1.22 sh scripts/check.sh
set -e
test -z "$(gofmt -l .)" || { gofmt -l .; exit 1; }
go vet ./...
go test -race -count="${COUNT:-1}" -timeout 900s ./...
