# Feature: Schema Guard – Validate Records against `mapping_target_field` before Upload (Issue #12)

**Source:** [Zheng-Bote/mitm__delivery_cority#12](https://github.com/Zheng-Bote/mitm__delivery_cority/issues/12)
**Status:** Done (pending review)
**Base:** v0.23.0 → **Target Version:** v0.24.0

## 1. Feature Intent

Before a package is uploaded to Cority, every record is checked against the target field definition of its topic in `mapping_target_field`: required fields must be present and non-empty, no undefined keys may occur, every record must be a JSON object, and the request body must be well-formed JSON. Missing or wrong fields are transformation defects; they are caught before data leaves the system instead of being rejected by Cority. The check is controlled per job (`json_guard`: `off` | `warn` | `enforce`) and never converts or reformats any value.

## 2. Scope

- **Component:** `delivery-layer/mitm_delivery_cority` (new package `internal/schemaguard`, `internal/db/target_repo.go`, `internal/delivery/delivery.go`, `internal/delivery/cority_adapter.go`, `cmd/cority/main.go`, their tests, `README.md`, `CHANGELOG.md`, `Cargo.toml`).
- **Database:** reads the existing `mapping_target_field` table. **No schema change.**
- **Out of scope (decided):** full JSON Schema (formats, patterns, types beyond "non-empty"); a separate guard process or repository; validation in the transformation layer; the Apigee adapter; a `Must` rule in `delivery-layer.sdd`.

## 3. Requirements (EARS)

| ID | Requirement |
|---|---|
| R1 | The job **shall** accept an optional job argument `json_guard` with the values `off`, `warn`, `enforce`; a missing or empty value **shall** mean `off`. **When** the value is anything else, the job **shall** fail at start with a clear error. |
| R2 | **Where** `json_guard` is `off`, the system **shall** behave exactly as before (no field query, no validation, identical payload). |
| R3 | **Where** `json_guard` is not `off`, the system **shall** load the field definitions of the topic from `mapping_target_field` once per run, using for each `field_name` only the row with the highest `version`. |
| R4 | **Where** `json_guard` is not `off`, **when** the topic has no rows in `mapping_target_field`, the job **shall** fail at start with a clear error and send nothing. |
| R5 | The system **shall** validate each record after decryption and string conversion, immediately before upload, i.e. exactly the record that is sent. |
| R6 | The system **shall** report a violation **if** a record is not a JSON object (`not_object`), a required field (`is_required = true`) is absent (`missing`) or empty `""` (`empty`), or a key is not a `field_name` of the topic (`unknown_field`). Keys **shall** match `field_name` exactly (1:1, case-sensitive). |
| R7 | **Where** `json_guard` is `warn`, the system **shall** audit-log violations and upload all records. |
| R8 | **Where** `json_guard` is `enforce`, the system **shall** withhold each invalid record as `RejectedRecord{ErrorCode: "SCHEMA_INVALID"}` (stored in the DLQ with its original, still encrypted payload) and upload the valid records of the package. **When** all records of a package are invalid, nothing **shall** be uploaded. |
| R9 | Audit messages and DLQ error messages **shall** contain package/idempotency key, record index, field name and violated rule only, and **shall never** contain field values. |
| R10 | The validation **shall** be read-only: it **shall not** decode, re-encode, convert or reorder any value. For valid records the uploaded body **shall** be byte-identical in all three modes; large integers (> 2^53) and decimal strings **shall** remain unchanged. |
| R11 | **Where** `json_guard` is not `off`, the system **shall** verify the upload body with `json.Valid` before sending; **when** it is invalid, the package **shall** fail non-transiently (`INVALID_PAYLOAD`) and **shall not** be sent. |
| R12 | **When** marshalling the upload body fails, the package **shall** fail non-transiently (`INVALID_PAYLOAD`) in every mode; an empty or partial body **shall never** be sent. |
| R13 | **Where** `json_guard` is not `off`, the system **shall** audit-log at start the mode and the number of fields with their versions, and per package the number of checked and invalid records. |
| R14 | The system **shall** prepare the records (decryption, string conversion, validation) before the upload slowdown, the Retry-After pause and the authentication; **when** a package has no sendable record left, the system **shall not** wait, **shall not** authenticate and **shall not** upload. |
| R15 | The package audit line **shall** state what was sent: `delivered successfully` only if no record was withheld; `delivered successfully: <n> records sent, <m> records withheld (DLQ)` if some were withheld; `nothing sent, all <m> records withheld (DLQ)` if all were withheld. |

## 4. Acceptance Criteria

- [x] AC1 (R1, R2): `json_guard` parsing: missing/empty → `off`; `off`/`warn`/`enforce` accepted; any other value fails the job at start (unit test). `off` performs no field query and produces the same payload as v0.23.0 (unit test).
- [x] AC2 (R3): With rows `(A, v1, required)` and `(A, v3, not required)` the effective definition of `A` is v3, not required; fields that exist only in a lower version are kept (unit test of the field resolution / SQL).
- [x] AC3 (R4): `warn`/`enforce` with no field rows for the topic fails the job at start, nothing is sent (unit test).
- [x] AC4 (R5, R6): `schemaguard` reports `not_object`, `missing`, `empty`, `unknown_field`; `department.code` against field `Department.Code` yields `unknown_field` + `missing` (if required) (unit tests).
- [x] AC5 (R7, R8): `warn` uploads all records and logs violations; `enforce` withholds invalid records as `SCHEMA_INVALID` with the original payload and uploads the rest; a package with only invalid records uploads nothing (adapter tests with an `httptest` server).
- [x] AC6 (R9): Tests assert that audit lines and `RejectedRecord.ErrorMessage` contain no field value.
- [x] AC7 (R10): Byte-for-byte comparison of the uploaded body for valid records in `off`, `warn` and `enforce`, including an integer > 2^53 and a decimal string (adapter test).
- [x] AC8 (R11, R12): Marshal failure and invalid body return `INVALID_PAYLOAD` (non-transient) and no HTTP request is made (unit tests).
- [x] AC9 (R13): Start and per-package summary audit lines are written (unit test).
- [ ] AC10: Version `0.24.0` in `main.go`, `cority_adapter.go`, `Cargo.toml`, `CHANGELOG.md`; `README.md` documents `json_guard`.

## 4a. Change after Dev Test (2026-12-02)

First Dev run with `enforce` withheld every `Employee` record (`unknown_field "Inactive"`, caused by a mapping rule of the Employee source pointing to the `Org` target field `Inactive`). Two weaknesses surfaced and were added as R14/R15: packages without sendable records still waited for the 30 s slowdown and logged in, and they were reported as "delivered successfully".

## 5. SpecDD Architecture Alignment

- **Architecture:** Isolated within `delivery-layer/mitm_delivery_cority`; `internal/schemaguard` has no dependency on delivery, DB or crypto packages, so it can later move to its own Go module unchanged.
- **Security:** Validation runs in-process on the decrypted records; no plaintext leaves the process, no values are logged. KEK handling and envelope decryption remain untouched.
- **Logging separation:** violations and summaries go to `job_audit_logs` (IPC audit events); start-up configuration errors follow the existing `failf` path.
- **DLQ:** invalid records use the existing `RejectedRecord` → `InsertRejectedRecords` path, like `DECRYPT_FAIL`.
