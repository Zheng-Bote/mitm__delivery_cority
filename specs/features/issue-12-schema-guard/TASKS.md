# Work Breakdown: Issue #12

All tasks affect **Component** `delivery-layer/mitm_delivery_cority`. Order is binding (contracts first).

- [ ] **T1 – Module `internal/schemaguard` (+ test)**: `Mode`/`ParseMode`, `Field`, `Schema`/`New`, `Validate`, `Violation`, `Summary`; tests for all rules, exact key matching, no values in violations. (R1, R6, R9; AC1, AC4, AC6)
- [ ] **T2 – Contract (`delivery.go`)**: `TargetConfig.GuardMode`, `TargetConfig.Schema`. (R5)
- [ ] **T3 – Repository (`target_repo.go` + test)**: `GetTargetFields` with highest version per `field_name`. (R3; AC2)
- [ ] **T4 – Adapter (`cority_adapter.go` + test)**: validation in `Send()` (warn/enforce), `SCHEMA_INVALID` rejects with original payload, audit lines without values, per-package summary, `json.Marshal` error + `json.Valid` in `upload()`; byte-identity test incl. integer > 2^53. (R5–R12; AC4–AC8)
- [ ] **T5 – Main (`main.go` + test)**: `json_guard` job arg, field loading, start-up failure on invalid mode / no fields, start audit line. (R1–R4, R13; AC1, AC3, AC9)
- [ ] **T6 – Docs & Version**: README (`json_guard`), CHANGELOG, `Cargo.toml`, `main.go`, `cority_adapter.go` → `0.24.0`. (AC10)
- [ ] **T7 – Converge & Verification**: `gofmt -l`, `go vet ./...`, `go test -race ./...`, `./build.sh` / `go build`.
