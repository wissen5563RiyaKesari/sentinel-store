# Low-Level Design: sentinel-store

Component LLD for Project Sentinel. Covers HLD C4, C5 and C6; repository ownership of C4 is **to confirm**.

| Item | Value |
|---|---|
| Repo | `sentinel-store` |
| Owners | Java dev 2; Java lead owns outcome-log and transaction boundaries; QA owns integration testing (BRD section 13, HLD 15) |
| Estimate | 34 h (section 7) |
| Depends on | Pack, database, contract, feed, Hospital and platform interfaces; cross-repo contracts **to confirm** |
| Status | Draft v1; not independently reviewed |

## 1. Purpose and scope

Implement the BRD Spec C deliverable: a typed, queryable star-schema store for accepted and rejected records, without CLOB or BLOB columns. Provide workflow persistence, raw-record archival, and exports for consumers and scoring (HLD 5, 8 and 14).

**In scope:** Liquibase schema, typed persistence, state transitions, directory persistence interface, raw archive, six reports, export views, stand-alone tests and documentation.

**Out of scope:** validation and Kafka offsets (`sentinel-feed-service`); lifecycle, retry and directory orchestration (`sentinel-hospital-service`); schemas/POJOs (`sentinel-contract`); deployment and end-to-end scoring (`sentinel-platform`); conversion and UI (`sentinel-converter`, `sentinel-console`). Repo ownership and artifact names are **to confirm**.

## 2. Interfaces with other repos

All signatures, packaging, transaction-manager sharing and table ownership below are proposed, **to confirm** with the named owners; no counterpart LLD is present in this workspace.

| Counterpart | Store provides | Store needs | Status |
|---|---|---|---|
| `sentinel-feed-service` | Synchronous write/workflow API, archive path, transaction-participating repositories and exports | Ordered validation result, exact raw bytes, topic/partition/offset, transaction and acknowledgment orchestration | **to confirm** |
| `sentinel-hospital-service` | Case/audit schema, fact and archive references, person lookup/upsert and hospital export | Case/audit mutations in the same DB transaction; late-user load and replay | **to confirm** |
| `sentinel-contract` | Typed adapter boundary for model values | Versioned envelope types and schema semantics | **to confirm** |
| `sentinel-platform` | Liquibase entry point, database configuration, three export views and six parameterized reports | Isolated database, scorer/export invocation and integration fixtures | **to confirm** |
| `sentinel-converter` | Same isolated-schema persistence contract and state export | Separate dual-run schema, messages and reconciliation | **to confirm** |

No HTTP endpoint is specified for this library. Shared table ownership and migration sequencing are **to confirm**; Hospital case lifecycle remains with Hospital, even if its tables are created here.

## 3. Repo structure

```text
sentinel-store/
  docs/                         design, plan, runbook
  src/main/java/                workflow, persistence and archive APIs
  src/main/resources/db/        Liquibase changesets and six SQL reports
  src/main/resources/           application configuration
  src/test/                     unit, migrations and database integration tests
  scripts/                      read-only environment checks
  data/                         byte-identical selected pack fixtures
```

## 4. Design

### 4.1 Schema and data mapping

All objects are versioned Liquibase changesets; test fresh migration and repeated update (BRD Spec C; HLD 8.1-8.2). Oracle 23 Free is primary; PostgreSQL 16 is the approved fallback, with dialect-specific changesets only when necessary. Do not silently substitute an in-memory database for database integration tests. Use UTC-aware timestamps and decimal types; identifiers, status, flags and paths use bounded typed columns. Do not create CLOB/BLOB, including Liquibase-managed application columns. Explicitly document monthly business-date partitioning as used or not used; default not used until supported and tested.

| Object | Grain, constraints and behavior |
|---|---|
| `DIM_MODEL`, `DIM_WORKFLOW`, `DIM_SOURCE`, `DIM_ACTION`, `DIM_PRIORITY`, `DIM_CONTRACT_VERSION`, `DIM_DATE` | Surrogate keys and unique natural codes; seed idempotently; fact business date references `DIM_DATE`. |
| `DIM_PERSON` | Unique UID, name, desk, region, active; `UID VARCHAR(20)`, `NAME VARCHAR(200)`, `DESK VARCHAR(100)`, and `REGION VARCHAR(16)`. The loader requires UID `u` plus five digits, region EMEA/AMER/APAC, and active Y/N. Upsert initial and late directory rows without changing historical facts. Preserve unresolved UID as a typed value when no person exists; nullable lookup keys permit referential rejects. |
| `FACT_FEED_RECORD` | One accepted or rejected record/version with message ID, zero-based record index, event key, version, latest flag, dimension keys, status, comments, timestamps, validation flag, reason, topic, partition, offset and archive path; unique `(MESSAGE_ID, RECORD_INDEX, VERSION_NO)`. Permit missing/invalid business fields without rejecting the fact; preserve original in archive. |
| `DTL_SIGN`, `DTL_ALERT`, `DTL_BREACH` | At most one typed detail per fact; map model fields from pack `contract/field_dictionary.csv` and schema; optional nullable fields for rejected data. Preserve valid protected `isTechnical` from creation for accepted versions. |
| `CHILD_ALERT_SUBJECT`, `CHILD_BREACH_LIMIT` | Fact key, zero-based position and typed fields; unique fact/position. Store UID even if lookup is absent. |
| `FACT_EXTRA_FIELD` | Fact key, field path and typed string/number/date; string at most 4,000 characters; invalid or oversized values must not roll back the main record. |
| `CONTROL_EVENT` | Event-key primary key, model/workflow, status, owner, current version, last-modified, closed, protected breach value and latest fact key. |
| `OUTCOME_LOG` | Record or whole-message outcome, nullable event key, record index and fact link, reason, source/workflow routing, Kafka coordinates and `CREATED_TS`; whole-message index exports as `*`. Do not assume one outcome per fact. |
| `PROCESSED_MESSAGE`, `PROCESSED_RECORD` | Message identity type/value, expected record count and completion flag; one completed row per message identity and record index. See P3 and P4. |
| `HOSPITAL_CASE`, `HOSPITAL_CASE_EVENT` | Case and ordered immutable audit records; nullable fact/record link for envelope failures; retain source/workflow, Kafka coordinates and archive paths without raw payload columns. Referential cases start in `NEW` with `WAITING_REFERENCE=true`. Exact shared schema and waiting representation are **to confirm**. |

Indexes cover `(EVENT_KEY, IS_LATEST)`, workflow/business date and `(VALIDATION_FLAG, RECEIVED_TS)` using physical joins or denormalized indexed keys as appropriate. Dimension natural keys are unique. Rejected, ignored and malformed-message version assignment, overlong values and latest semantics need a shared decision (P5); never truncate a key and treat it as the original identity.

`DirectoryCsvLoader` streams UTF-8 CSV records and retains at most `sentinel.store.directory.batch-size` rows at once. PostgreSQL uses `INSERT .. ON CONFLICT (UID) DO UPDATE`; Oracle uses `MERGE` and retries bounded ORA-00001 UID races because concurrent Oracle `MERGE` operations can still collide on a previously absent key. SQL lives in `src/main/resources/sql/directory/`. Inputs are validated before their batch is written: required headers/values, UID format, active flag, region, and schema lengths; overlong name/desk/region values fail with source, CSV record and field context rather than being truncated. Reader/parser resources are closed with try-with-resources. Logs contain source, progress, record ranges and exception stacks, not person values. Concurrent imports with conflicting attributes are last-writer-wins; source-version precedence is **to confirm**.

`FeedRecordWriter.write(FeedRecordInput)` requires an active caller-owned transaction and returns the generated fact key. It resolves dimensions and persons, upserts a business-date dimension row, and writes model details and array children. Rejected fields that cannot fit typed columns are null, with original bytes available through `RAW_FILE_PATH`; unrepresentable accepted values fail instead of being silently dropped. Decimal columns use `DECIMAL(38,10)`; record and received timestamps use timezone-aware columns. Extras use escaped JSON-pointer paths and typed values, with a savepoint so a recoverable extra-field write failure does not roll back the main record. Unknown UID text is retained with a null person key. Version, latest flag, accepted/rejected decision and archive path are supplied by the caller; their cross-repo contract remains **to confirm** (P1/P5).

### 4.2 Workflow and record transaction

For a validated record, lock the existing `CONTROL_EVENT` row or use an equivalent optimistic compare-and-update; use a unique key to arbitrate concurrent creates. In BRD Spec B order: CREATE existing is ignored; UPDATE/CLOSE unknown is a business-rule rejection; stale timestamp is ignored before closed-event rejection; directory failure follows closed check. CREATE produces version 1; UPDATE increments version and keeps original `isTechnical` on a breach, recording `PROTECTED_FIELD_IGNORED:isTechnical` on the accepted outcome; CLOSE increments and marks closed. Accepted transitions atomically move the latest marker; rejected records do not alter current state. The validator owns decision ordering; store must enforce state invariants again under concurrency.

The caller supplies a single database transaction per record containing outcome, applicable fact/detail/children, control-event mutation and any case (BRD Spec B; HLD 8.4). A database savepoint around best-effort extra-field writes rolls back only extras on a recoverable failure; verify database and transaction-manager support, and report degraded extras. If a failure invalidates the entire connection/transaction, do not claim a commit: roll back and retry. Persist durable per-record progress so a crash after one record of a multi-record envelope does not skip its remaining records; coordinate message completion and duplicate delivery with feed ownership (P3/P4). The caller acknowledges Kafka only after the relevant commits; archive is outside the database transaction.

`WorkflowEngine.apply` participates in the caller's transaction, locks the current event row, creates/updates the fact and state together, and returns an outcome, reason, version and fact key. A unique event key plus savepoint isolates a competing CREATE; accepted updates demote the prior latest fact and advance the locked state atomically. For a breach, the input record is copied before restoring its original protected value; the archive remains the caller's original record.

`MessageProgressStore.beginRecord` locks or creates the message row and returns `READY`, `RECORD_COMPLETE` or `MESSAGE_COMPLETE`; the caller processes only `READY`, then invokes `finishRecord` after its record effects in the same transaction. Completion is marked only when all expected indexes are committed. Identity is a composite of `DELIVERY_ID` or `RAW_SHA256` and its value, so a valid message ID cannot collide with an unparseable payload digest. A malformed message uses one synthetic index. The invalid-envelope identity policy and consumer integration remain **to confirm** (P3/P4); this API does not itself persist outcomes/cases or acknowledge Kafka. Row locks prevent lost updates but do not solve cross-partition source ordering (P8).

`RecordTransactionService` owns the Spring record transaction and coordinates progress, workflow or rejected fact, outcome, and any case with its `OPENED` audit event. It accepts a final, ordered upstream validation decision; it does not implement checks 1-12, retry scheduling, DLQ publication or offset acknowledgement. Per the user's OI-10 decision, whole-envelope validation failures create an outcome and progress without a fact or case; transient envelope failures retain their case. Duplicate deliveries create an ignored outcome and no new fact or case. Callers must stop processing that delivery when `DUPLICATE_DELIVERY` is returned. Recoverable extra-write failures roll back only extras; connection-class failures propagate as retryable transaction errors. The retry owner decides when attempts are exhausted and supplies the transient outcome name, which remains **to confirm**.

### 4.3 Archive

Write verbatim record bytes to `archive/<topic>/<yyyy>/<mm>/<messageId>_rec<n>.json` and store the relative path (BRD Spec C). Extract exact record bytes without JSON reserialization; message-level malformed bytes need a separate safe archive representation **to confirm**. Validate topic and encode unsafe identifier bytes into a deterministic filename without directory traversal; maintain original ID in the database. Write a temporary file in the same directory and atomically publish it; on retry compare existing bytes and reject a same-path/different-content collision. Create archive before DB commit; on DB rollback the orphan remains safe for retry and is never deleted automatically. Whole-message archive naming, retention and cleanup require agreement (P6).

### 4.4 Exports and reports

Views are implemented as PostgreSQL/Oracle dialect-specific Liquibase definitions derived from shared context section 5; no counterpart LLD is available. `V_OUTCOME_EXPORT`: messageId, recordIndex (`*` for envelope), eventKey, outcome, reasonCode, createdTs. `V_STATE_EXPORT`: eventKey, workflowCode, status, closed as `True`/`False`, versions, lastModified. `V_HOSPITAL_EXPORT`: messageId, recordIndex (`*` for envelope), eventKey, failureClass, reasonCode, caseState, replayOutcome. Preserve UTC and stable CSV header names; duplicates must not be hidden by map-based comparison. The exporter uses a validated explicit schema, PostgreSQL `search_path` or Oracle `CURRENT_SCHEMA`, and CRLF CSV rows. `replayOutcome` is an empty field until a replay is recorded.

Parameterized SQL reports (BRD Spec C, HLD 8.3): `ReportRepository` loads Q1-Q6 from `src/main/resources/sql/reports/`; `SchemaContext` activates PostgreSQL `search_path` or Oracle `CURRENT_SCHEMA` on the actual JDBC connection used to execute report/export statements. Q1 rejects for a source and business-date key, Q2 lists every fact version oldest by last-modified/version, Q3 requires open TRADE_AMEND notional strictly above EUR 1,000,000, Q4 matches subject UID, Q5 requires breach/limit strictly above 125%, and Q6 returns received/accepted/rejected/waiting counts by UTC report date and source. PostgreSQL maps `public` to `public`; Oracle maps `public` to app schema `SENTINEL`. Report result keys are normalized to lowercase and invalid schema/dates/IDs fail before query execution. Q6 envelope outcomes, duplicate deliveries and `WAITING_REFERENCE` treatment remain **to confirm** (P7); current implementation distinguishes waiting cases from rejected outcome rows and uses UTC timestamps for report dates. Query tests check complete rows and strict boundaries, not SQL execution alone.

## 5. Test strategy

| Layer | Where it lives | Tooling | What it covers | Runs |
|---|---|---|---|---|
| Unit | `src/test/java` | JUnit 5, Mockito | Mapping, transitions, archive safety and malformed inputs | every commit |
| Integration | `src/test` | Maven, Liquibase, JUnit 5, Testcontainers | Oracle and PostgreSQL migration, transactions, reports, isolation and failure injection | CI; primary and fallback where available |
| End-to-end | platform and owning repos | scorer and real services | Cross-repo contracts and acceptance gates | integration milestones |

**Acceptance traceability** (BRD section 12; HLD 14): counts below are from the pack probe.

| AT or requirement | Covered by | Fixture from the pack | Needs other repos |
|---|---|---|---|
| AT-1, Spec B outcome transaction | Outcome export comparison and rollback tests | `expected/expected_outcomes.csv` (1,205 rows); `kafka/*.jsonl` | feed, Hospital, platform |
| AT-2, Spec B actions | State comparison including versions/closed | `expected/expected_final_state_initial.csv` (619 rows) | feed, platform |
| AT-3, Spec D case linkage | Case export and atomic case/fact tests | `expected/expected_hospital_cases.csv` (37 rows); four envelope cases conflict with the user's audit-only decision (feed plan OI-12) | feed, Hospital, platform |
| AT-4, directory and replay | Late user upsert and state/case comparison | `reference/directory_users_late.csv` (8 rows); `expected/expected_final_state_after_hospital.csv` (645 rows) | feed, Hospital, platform |
| AT-5, isolated store | Independent dual schema and state export | `expected/expected_dual_run_differences.csv` (27 rows) | converter, feed, platform |
| AT-6, duplicate delivery | Duplicate token, partial-message crash and fact invariants | `kafka/*.jsonl`; `expected/expected_outcomes.csv` (1,205 rows) | feed, Hospital, platform |
| AT-7, persistence throughput | Correct count and timing in full volume run | `tools/gen_volume.py` | feed, platform |
| AT-8, rollback and recovery | Fault-inject DB failure, assert no partial commit; full retry gate | `kafka/*.jsonl` | feed, Hospital, platform |
| AT-9, Spec C six queries | SQL result and strict-boundary tests | `kafka/*.jsonl`; initial state CSV (619 rows); targeted synthetic rows | feed and platform for full loaded-data acceptance |
| Spec C schema, archive, non-blocking extras | Metadata inspection, verbatim round trip, injected extra failure | `contract/field_dictionary.csv` (37 rows); `kafka/*.jsonl` | none for stand-alone tests |
| Spec B referential/protected fields | Unknown UID and immutable breach transition tests | `reference/directory_users.csv` (400 rows); `kafka/sentinel.feed.breach.jsonl` | feed for ordered validation |
| AT-10, case audit storage | Case/audit persistence tested locally; UI end-to-end gate | `expected/expected_hospital_cases.csv` (37 rows) | Hospital, console, platform |

## 6. Configuration

| Key | Default | Notes |
|---|---|---|
| `spring.datasource.url` | none | Required through `SENTINEL_STORE_DB_URL`; no shared local database fallback. |
| `spring.datasource.username` / `spring.datasource.password` | environment-only | `SENTINEL_STORE_DB_USERNAME` and `SENTINEL_STORE_DB_PASSWORD`; never stored in git. |
| `spring.liquibase.change-log` | `classpath:db/changelog/db.changelog-master.xml` | Versioned schema entry point; migration runs against the explicitly configured database. |
| `spring.datasource.hikari.maximum-pool-size` | 4 | Override with `SENTINEL_STORE_POOL_SIZE`; coordinate with consumer concurrency. |
| `sentinel.store.archive-root` | `./archive` | Component-owned directory; path relative to configured root. |
| `sentinel.store.directory.batch-size` | 250 | Maximum parsed directory rows held and sent to JDBC per batch; override with `SENTINEL_STORE_DIRECTORY_BATCH_SIZE`. |
| `sentinel.store.directory.oracle-unique-conflict-retries` | 2 | Bounded retries for Oracle unique UID races; override with `SENTINEL_STORE_ORACLE_UNIQUE_CONFLICT_RETRIES`. |
| `sentinel.store.lock-timeout` | 5s **to confirm** | DB lock bound; transient error is retried by caller. |
| `sentinel.store.contract-version` | `1.0` | Supported contract, supplied from configuration/contract. |
| `sentinel.store.business-time-zone` | `UTC` **to confirm** | Date bucketing and exports pending P7. |
| `sentinel.store.partitioning.enabled` | `false` **to confirm** | Demonstrate actual choice and compatibility. |

All timeout, backoff, batch-size, port and version values are configurable (BRD section 11); store does not own feed retry policy.

## 7. Task breakdown and estimate

| # | Task | Hours | When |
|---|---|---|---|
| 1 | Migration baseline, dimensions and directory persistence | 4 | HLD 15, build order 1 |
| 2 | Facts, details, children and rejected-value mapping | 5 | build orders 1-2 |
| 3 | Workflow, concurrent transitions and progress/idempotency | 5 | build order 2; hardening in 7 |
| 4 | Transaction, outcome, Hospital schema and extra isolation | 5 | build orders 2-4 |
| 5 | Platform export views and isolated schema | 4 | build orders 2 and 6 |
| 6 | Six reports and boundary fixtures | 4 | build orders 2-3 |
| 7 | Verbatim archive writer and recovery | 4 | build orders 2 and 7 |
| 8 | Stand-alone quality, coverage and database compatibility | 3 | build order 7 |
| | **Total** | **34** | |

Start migrations and dimension/fact grain first, so workflow and the first score run have stable storage. Estimates are planning assumptions, not measured durations.

## 8. Risks and open questions

| ID | Item | Mitigation or decision needed |
|---|---|---|
| P1 | C4 ownership, library API and counterpart contracts **to confirm**; platform LLD absent | Agree interfaces, table migrations and versions with repo owners; integration gates remain blocked. |
| P2 | Pack Compose differs from shared context: actual `localhost:9092`, one listener and `sleep 10`, not the described corrected health-checked listeners | Pack is authoritative over context/HLD; platform owner to resolve Windows reachability and readiness before integration. |
| P3 | BRD AT-6 requires repeat feed without new cases, while HLD 12.1 excludes message IDs failing checks 1-3 | BRD prevails; **to confirm** practice-lead durable identity policy for invalid and unparseable messages; proposed raw-byte digest for unparseable input. |
| P4 | One message contains many records, but HLD 12.1 describes a unique message token in per-record transactions | **to confirm** feed/store progress and completion protocol; persist per-record completion and never skip remaining records after crash. |
| P5 | Spec C requires rejected facts but invalid keys, duplicate records, missing IDs and whole-message errors do not define safe fact/version identity | **to confirm** fact grain and nullable/surrogate representation; preserve raw bytes and no truncation collisions. Whole-message failures need outcome/case, not fabricated record facts. |
| P6 | Archive is outside DB atomicity; malformed envelope naming, filesystem durability and retention unspecified | **to confirm** with feed/Hospital; atomic publish, collision check, safe orphan reuse, no automatic deletion. |
| P7 | Q6 counts and timezone, case schema, referential waiting representation, transient outcome name and export field formats are not fully specified | **to confirm** with practice lead/platform/Hospital; defaults in 4.4, compare with full manifests. |
| P8 | Cross-partition order is not guaranteed by first-record Kafka key (HLD 12.2, Q4/R1) | **to confirm** feed strategy; DB locking prevents lost updates but does not restore source order; test real two-instance gate. |
| P9 | Docker daemon unavailable, host ports 1521/5432 already listening; Java 17 not found on PATH | Reprobe, use isolated dynamically allocated ports, secure Java 17 and a running daemon; never modify unrelated resources. |
| P10 | Savepoint failure handling, Oracle/PostgreSQL portability and case-table ownership are unverified | **to confirm** with owners; prove on both real engines; record unsupported partitioning and blockers. |
| P11 | Header IDs/record keys can exceed column widths or contain path separators | Preserve source bytes, validate safe encoding; agree representation for rejected values; test path traversal and collisions. |

## 9. Definition of done

- Liquibase creates and re-applies the full typed schema without CLOB/BLOB; dimensions and directory loads are idempotent and indexes are verified.
- Workflow, fact, outcome and case writes meet atomicity, protected-field, concurrency, partial-message recovery and rejected-record tests; extras failure does not block a healthy transaction.
- Archive preserves bytes, prevents traversal/collisions and tolerates retries; all three views match their agreed contracts.
- Six reports return the expected rows including strict boundaries; AT-2 and AT-9 are evidenced on real integrated data, and other relevant ATs pass their gates.
- New code has at least 80% line coverage, no blocker/critical static-analysis findings, and database Testcontainers tests run in CI; runbook and human review are complete.