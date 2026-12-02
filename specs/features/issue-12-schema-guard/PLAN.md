# Implementation Plan: Issue #12

## 1. Spec Chain & Authority

`mitm-2.sdd` → `delivery-layer/delivery-layer.sdd` (Owns `./**`) → `specs/features/issue-12-schema-guard/SPEC.md`.
No `.sdd` or database schema changes (decided: no new `Must` rule).

## 2. Architecture Check

| Constraint | Result |
|---|---|
| Envelope Encryption / KEK in RAM only | Unchanged; validation runs after decryption, in-process. |
| No sensitive values in logs | Violations carry field name and rule only (R9). |
| Logging separation | Violations/summaries → `job_audit_logs` via IPC audit; start-up errors via `failf`. |
| Exponential backoff & DLQ | Unchanged; invalid records use the existing `RejectedRecord` path. |
| Own `go.mod`, no new dependency | Plain Go, no JSON Schema library. |

## 3. Design

### A. `internal/schemaguard` (new, self-contained)
- `type Field struct { Name string; Required bool; Version int }`
- `type Mode string` with `Off`, `Warn`, `Enforce`; `ParseMode(s string) (Mode, error)` (`""` → `Off`).
- `type Schema struct` built by `New(fields []Field) (*Schema, error)`: error on empty list; for each `field_name` only the row with the highest `version` applies (resolved here, not in SQL, so it is unit-testable).
- `type Violation struct { Field, Rule string }`; rules `not_object`, `missing`, `empty`, `unknown_field`.
- `(*Schema).Validate(record any) []Violation`: read-only checks on the decoded record (`map[string]any`); deterministic order (sorted by field name) for stable logs/tests. Never reads values beyond the `""` check, never includes them in a `Violation`.
- `(*Schema).Summary() string`: e.g. `21 fields (versions: 1, 3)` for the start audit line.

### B. `internal/db/target_repo.go`
- `GetTargetFields(ctx, topic) ([]schemaguard.Field, error)` returns all rows; `schemaguard.New` resolves the highest version:
  ```sql
  SELECT field_name, is_required, version
  FROM mapping_target_field
  WHERE LOWER(topic) = LOWER($1)
  ORDER BY field_name, version
  ```
  (topic matched case-insensitively like the existing encrypted-fields query; `field_name` is taken verbatim.)

### C. `internal/delivery/delivery.go`
- `TargetConfig` gains `GuardMode schemaguard.Mode` and `Schema *schemaguard.Schema` (`json:"-"`).

### D. `internal/delivery/cority_adapter.go`
- In `Send()`: keep the original index and raw payload of each decrypted record (needed for `RejectedRecord`).
- After `convertToStrings`, if `GuardMode != Off`: `Validate` each record; on violations audit one line per record (`Record #<i> of package <key> violates schema: <rule> <field>, ...`); `Enforce` → `RejectedRecord{Index, Payload: raw, ErrorCode: "SCHEMA_INVALID", ErrorMessage: <rules+fields>}` and drop it from the upload; `Warn` → keep it. Per package audit `Schema guard (<mode>): <n> records checked, <m> invalid`.
- All records invalid (`enforce`) → existing "nothing to upload" path.
- `upload()`: handle the `json.Marshal` error (R12) and, if `GuardMode != Off`, check `json.Valid(finalBytes)` (R11); both return `DeliveryError{IsTransient: false, ErrorCode: "INVALID_PAYLOAD"}` before any request is built. `upload()` receives the mode via a parameter.

### E. `cmd/cority/main.go`
- `JobArgs.JSONGuard string` (`json_guard`); `schemaguard.ParseMode` → `failf` on error.
- If mode ≠ `off`: `targetRepo.GetTargetFields` → `schemaguard.New` (empty → `failf`, R4); set `targetConfig.GuardMode/Schema`; audit `JSON Guard: <mode>, <Summary()>`; else audit `JSON Guard: off`.

## 4. Risks / Notes

- One audit line per invalid record (same as `DECRYPT_FAIL`); a systematic transformation defect can produce many lines. Accepted for now (consistent with existing behaviour).
- `convertToStrings` keeps `json.Number` text verbatim (`fmt.Sprintf("%v")` of the string type), so no float conversion happens today; R10's test pins this.
