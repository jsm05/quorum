# Decisions log

Anything decided during a build session that differs from, or adds detail to, DESIGN.md. Newest at the bottom.

| Date | Milestone | Decision | Why | Changes DESIGN.md? |
|---|---|---|---|---|
| 2026-11-17 | M1 | Module path is `github.com/jsm05/quorum`, `go 1.24` in go.mod, Porcupine v1.3.1 vendored in `vendor/`. | The chat workspace cannot reach the Go module proxy (RISKS R-ENV-1). Vendoring means later sessions build offline. | No |
| 2026-11-17 | M1 | CI runs `go test -short`, the per-push subset. `make test` locally runs the full counts. | TEST_SPEC section 1: per-push CI runs a tenth of each count. | No |
