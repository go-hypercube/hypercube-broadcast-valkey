# Broadcast implementation

Follow the workspace broadcasting execution guide and selected plan. Do not begin a later transport plan implicitly.

Document declarations and ownership. Use bounded operations and buffers, with explicit cancellation and joins for owned work. Use distinguishable sentinels and sanitized printable errors. Publishers must honor context; do not simulate cancellation with detached goroutines. No automatic publication retries or replay.

Write meaningful contract tests before implementation. Synchronize tests with barriers rather than sleeps. Run `go mod tidy`, `make fmt`, `make lint`, `make test`, and `go test -mod=readonly -race -count=1 -timeout=5m ./...`. Required local verification uses installed Go 1.27.5 per the user override. Preserve protected sibling repositories.
