# Work Breakdown: Issue #12

All tasks affect **Component** `delivery-layer/mitm_delivery_cority`. Order is binding (contracts first).

- [x] **T1 – Module `internal/schemaguard` (+ test)**: `Mode`/`ParseMode`, `Field`, `Schema`/`New`, `Validate`, `Violation`, `Summary`; tests for all rules, exact key matching, no values in violations. (R1, R6, R9; AC1, AC4, AC6)
- [x] **T2 – Contract (`delivery.go`)**: `TargetConfig.GuardMode`, `TargetConfig.Schema`. (R5)
- [x] **T3 – Repository (`target_repo.go` + test)**: `GetTargetFields` with highest version per `field_name`. (R3; AC2)
- [x] **T4 – Adapter (`cority_adapter.go` + test)**: validation in `Send()` (warn/enforce), `SCHEMA_INVALID` rejects with original payload, audit lines without values, per-package summary, `json.Marshal` error + `json.Valid` in `upload()`; byte-identity test incl. integer > 2^53. (R5–R12; AC4–AC8)
- [x] **T5 – Main (`main.go` + test)**: `json_guard` job arg, field loading, start-up failure on invalid mode / no fields, start audit line. (R1–R4, R13; AC1, AC3, AC9)
- [x] **T6 – Docs & Version**: README (`json_guard`), CHANGELOG, `Cargo.toml`, `main.go`, `cority_adapter.go` → `0.24.0`. (AC10)
- [x] **T8 – Dev feedback (`cority_adapter.go`, `delivery.go`, `retry_engine.go`, `main.go` + tests)**: prepare/validate records before slowdown, pause and login; `SendResult.Sent`, `Result.SentRecords`; `packageDeliveredMessage`. (R14, R15; AC11, AC12)
- [x] **T7 – Converge & Verification**: `gofmt -l`, `go vet ./...`, `go test -race ./...`, `./build.sh` / `go build`.

## Converge Report

- R1–R15 and AC1–AC12 are satisfied; `gofmt -l`, `go vet ./...`, `go test -race ./...` and `./build.sh` pass.
- **Verified by unit tests:**
  - `TestParseMode`, `TestJobArgsJSONGuard`, `TestRunFailsOnInvalidJSONGuard` (AC1/R1)
  - `TestJSONGuardBodyIsByteIdenticalInAllModes` (AC1/R2, AC7/R10: integer > 2^53, `12.50`, leading zeros, `1e21`)
  - `TestHighestVersionPerFieldApplies` (AC2/R3)
  - `TestNewRejectsEmptyFieldList` (AC3/R4)
  - `TestValidateRules` (AC4/R6: `not_object`, `missing`, `empty`, `unknown_field`, 1:1 key matching incl. `department.code` vs `Department.Code`)
  - `TestJSONGuardEnforceWithholdsInvalidRecords`, `TestJSONGuardWarnSendsAllRecords`, `TestJSONGuardEnforceAllInvalidSendsNothing` (AC5/R7/R8, AC9/R13 per-package summary)
  - `TestValidateIsReadOnlyAndHidesValues` + `assertNoValues` in the adapter tests (AC6/R9)
  - `TestWithheldPackageSkipsSlowdownAndLogin` (AC11/R14), `TestSendReportsSentRecords`, `TestPackageDeliveredMessage` (AC12/R15)
  - `TestUploadEncodeErrorSendsNothing` (AC8/R12), `TestJSONGuardWithoutSchemaFails` (defensive `INVALID_CONFIG`)
- **Not covered by a unit test (needs a database):** the start-up path in `run()` that loads the fields (`GetTargetFields` → `schemaguard.New` → `failf` / start audit line). The SQL was checked read-only against the live database (21 `Employee` rows incl. `UDF1` v3).
- **R11 (`json.Valid`)** cannot be triggered by a test: `json.Marshal` already rejects invalid output (including invalid `json.RawMessage`), so the check is an explicit safeguard that only matters if body construction changes.
- **R14 side effect:** when a Retry-After pause ends after the run deadline, records are now decrypted/validated (and violations audit-logged) before the run is postponed, so these audit lines can repeat in the next run.
