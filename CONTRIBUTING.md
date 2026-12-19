# Contributing to CoordinatorDB Go Client & Driver

Thank you for your interest in contributing to `coordinatordb-go`!

## Design Principles

1. **Zero runtime dependencies** — rely solely on the Go 1.21+ standard library. Never add external dependencies to `go.mod`.
2. **Go 1.21+ compatibility** — keep all code compiling and passing `go vet` and `go test -race` cleanly on Go 1.21+.
3. **First-class IDE autocomplete & GoDoc** — every exported type, field, constant, and function must have crisp GoDoc comments and strong types instead of untyped strings or maps.
4. **Verify against live CoordinatorDB** — every protocol, SQL type, batch, transaction, or `database/sql` change must be backed by both unit tests and live tests in `integration_test.go`.

## Local Development

```bash
# Format & static checks
gofmt -w .
go vet ./...

# Run unit + live integration tests with race detector
COORDINATORDB_BINARY=../database/target/release/coordinator-db go test -race -v ./...

# Run benchmarks
go test -bench=. -benchmem -run=^$ .
```

## Pull Request Checklist

- [ ] `gofmt -l .` produces no diff and `go vet ./...` passes with zero warnings
- [ ] `go test -race -count=1 ./...` passes against a live `coordinator-db` binary
- [ ] `go.mod` remains zero-dependency
- [ ] `README.md` and `CHANGELOG.md` are updated for user-facing changes
