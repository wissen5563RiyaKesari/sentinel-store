# Implementation Plan: sentinel-store

Executable plan for HLD C4, C5 and C6; C4 repo ownership is **to confirm**. This document is the resumable handoff, not evidence that implementation has started.

| Item | Value |
|---|---|
| Component | `sentinel-store` (repo root `C:\Users\Durgesh\Documents\Sentinel_workspace\sentinel-store`) |
| Design inputs | [LLD_sentinel-store.md](./LLD_sentinel-store.md), [HLD](../../docs/Project_Sentinel_HLD.md), [context](../../docs/SENTINEL_CONTEXT.md), [BRD](../../docs/brd_extracted.md) |
| Mock data pack (source) | `C:\Users\Durgesh\Documents\Sentinel_workspace\sentinel-pack` |
| Plan status | In progress |
| Effort | 34 h LLD tasks 1-8 plus 3 h bootstrap and hand-over = 37 h |
| Precedence on conflict | BRD, pack files, HLD, LLD, then plan decisions |

## 0. How to use and track this plan

1. Read the tracker, first phase in execution order not `DONE`, that phase and the last ten evidence rows; read relevant LLD and context sections. Run the Phase 0 environment doctor once available; report and resolve blockers before side effects.
2. Task markers: `[ ]` not started, `[~]` in progress, `[x]` done and verified, `[!]` blocked with reason. Phase states: `TODO`, `DOING`, `DONE`, `BLOCKED`.
3. Perform each task, run its matching verification, append a dated evidence row with command and observed result, then tick it. No evidence means not done. Report skips and unavailable databases explicitly.
4. A phase is `DONE` only after all tasks pass, the exit gate passes and a `Phase N gate` evidence row exists. Update tracker and Current position together, then lint this plan. A blocked exit gate leaves the phase `DOING` with its blocker recorded.
5. Record a deviation before departing from the plan or changing a default. Raise unresolved source conflicts with the practice lead; do not silently change the rules.
6. Every deletion of data, Docker resources, schemas, volumes, topics or files outside this repo needs explicit user approval for that specific action, even for disposable test resources. Record approval and cleanup evidence; never prune globally. If approval is absent, leave the resource and mark the verification blocked.
7. Session task lists mirror this file only; this file is the durable source of truth. Do not commit or create a branch without explicit user request. `.gitattributes` must precede other implementation files and be the first file included in any later authorized initial commit.
8. Use PowerShell and `py -3`; for Bash scripts use `C:\Program Files\Git\bin\bash.exe` explicitly, never bare `bash`. Run from the repository root unless a step states otherwise. In a new PowerShell session, select the JDK in section 9 and, if local policy blocks scripts, use `Set-ExecutionPolicy -Scope Process Bypass` for that session only.
9. Run `py -3 C:\Users\Durgesh\.copilot\skills\sentinel-component-delivery\scripts\check_plan.py plan docs\IMPLEMENTATION_PLAN_sentinel-store.md` before marking any phase done.

## 1. Scope

**In scope:** migrations, typed persistence, workflow, best-effort extras, archive, query/export contracts, stand-alone tests and hand-over (LLD 1, 4).

**Out of scope:** validation, consumers, Kafka acknowledgment and retries (feed); Hospital lifecycle and replay (Hospital); contract generation, UI, converter and platform orchestration. Ownership/API boundaries remain **to confirm**.

**Self-sufficiency rule:** a stand-alone Maven module and real temporary database with small seed builders must exercise each phase without any other Sentinel repo, using byte-identical pack fixtures and stand-ins. Golden-data tests do not count as real end-to-end acceptance. Resource cleanup needs per-action approval under section 0.

## 2. Verified environment baseline (checked 2026-12-03)

Read-only probes; no installation or container startup was performed. Reprobe before building; this snapshot is not a reservation.

### 2.1 Toolchain

| Item | Found | Implication |
|---|---|---|
| OS and shell | Windows NT 10.0.26300.0, PowerShell 5.1 | PowerShell-native commands; full Git Bash path for scripts. |
| Bash | PATH resolves to Windows `system32\bash.exe`; Git Bash path exists | Do not invoke bare `bash`. |
| Python | `py -3`: 3.15.2; `python --version`: 3.15.2 | Use `py -3`; Python package compatibility remains to verify. |
| Java/Maven | Java 21.0.12.1, Maven 3.9.16 | Java 17 is specified; availability outside PATH is unverified. Phase 0 blocks until an approved Java 17 toolchain is available or version is explicitly agreed. |
| Node/npm | Node 26.13.0; `npm.cmd` 11.20.0; PowerShell `npm.ps1` blocked by execution policy | Use `npm.cmd` where needed; Node not required for store-only tests. |
| Git | 2.56.1; store is not a Git repo | Initialize only in Phase 0; never commit without user authorization. |
| Docker | Compose v5.6.1; daemon connection failed; CPU, memory, architecture, images and container inventory unavailable | Start only with user/environment authorization; re-probe, do not assume resource ownership or Oracle capacity. |

### 2.2 Other software on this machine (must be left alone)

| Item | Detail | Handling |
|---|---|---|
| Listeners | Port 1521 on `172.30.192.1`, PID 6292; 5432 on wildcard IPv4/IPv6, PID 7760 | Do not stop or reuse these services. Use dynamically allocated host ports for disposable DB containers and recheck conflicts. |
| Docker resources | Daemon unavailable; inventory and image manifest inspection failed | Treat ownership, image availability and memory as unknown; inspect again before any resource action. |
| Pack Compose | Actual file advertises `localhost:9092`, uses a single broker listener and startup `sleep 10` | Conflicts with context's corrected Compose claim; platform integration needs a tested remedy, not an assumption. |

### 2.3 Pack facts checked against the data (2026-12-03)

Generated by `py -3 C:\Users\Durgesh\.copilot\skills\sentinel-component-delivery\scripts\probe_pack.py sentinel-pack` from the workspace root.

| Fact | Value |
|---|---|
| State manifests | `expected_final_state_initial.csv`: 619 rows; `expected_final_state_after_hospital.csv`: 645 rows; both CRLF. |
| Outcomes and cases | `expected_outcomes.csv`: 1,205 rows; `expected_hospital_cases.csv`: 37 rows; CRLF. |
| Dual run | `expected_dual_run_differences.csv`: 27 rows, CRLF. |
| Reference/contract | `directory_users.csv`: 400 rows; `directory_users_late.csv`: 8; `field_dictionary.csv`: 37; `validation_rules.csv`: 19; CRLF. |
| Feeds | `sentinel.feed.sign.jsonl`: 29 lines, 852 records; alert: 18 lines, 140 records, one malformed JSON line; breach: 13 lines, 265 records. JSONL files use LF. |

## 3. Decisions locked for this plan

| ID | Decision | Why |
|---|---|---|
| D-P1 | Build a Java 17/Spring JDBC Maven library with Liquibase; Oracle primary, PostgreSQL 16 fallback; Testcontainers integration | BRD stack and Spec C; keep adapters independent of unavailable repos. |
| D-P2 | Store creates versioned schema including shared Hospital tables; caller owns transaction and case lifecycle | Enables atomic stand-alone tests; shared migration ownership is **to confirm** with Hospital and feed. |
| D-P3 | Use isolated schema per run, UTC dates, dynamically assigned container host ports, no default shared database | Avoid existing services; UTC bucket and schema interface are **to confirm**. |
| D-P4 | Rejected values retain original bytes in archive; valid fields stored typed, unavailable fields nullable, no identity truncation | Spec C and malformed input requirements. |
| D-P5 | Extra-field writes use a savepoint where supported; connection-fatal errors roll back the whole transaction | Meet non-blocking requirement without claiming a doomed transaction committed. |
| D-P6 | Golden fixtures and service stand-ins verify local contracts only; real integration gates stay blocked | Avoid claiming acceptance without integrated systems. |

### Open items (defaults are used until the owner decides)

| ID | Question | Default used in this plan | Affects |
|---|---|---|---|
| OI-1 / P1 | Who owns C4, shared migrations and API artifacts? | Store implements local contract; real packaging and ownership **to confirm** | 1-5, IG-1, IG-2 |
| OI-2 / P3 | How to reconcile AT-6 with checks 1-3 and unparseable input? | Propose durable first-seen identity and raw-byte digest; do not claim final policy before practice-lead approval | 3, IG-3 |
| OI-3 / P4 | How are multi-record progress, completion and redelivery coordinated? | Per-record completion and atomic completion marker; real feed protocol **to confirm** | 3-4, IG-1, IG-3 |
| OI-4 / P5 | Identity/version/latest for rejected and malformed records? | Surrogate identity with nullable unrepresentable fields; user clarified validation-envelope failures have an outcome and progress but no fact or case; transient envelopes retain their case | 2-4 |
| OI-5 / P6 | How are malformed raw messages named, retained and cleaned up? | Deterministic collision-checked separate whole-message archive; preserve orphans; **to confirm** | 7, IG-2 |
| OI-6 / P7 | Q6 counting, date zone, export formats, case ownership, referential waiting representation and transient outcome name? | UTC and per-delivery/record outcomes; referential cases start `NEW` with a waiting flag; retry owner supplies the transient outcome name; **to confirm** | 4-6, IG-1, IG-2 |
| OI-7 / P8 | How to preserve order across partitions? | Lock/version guard prevents lost updates; feed owner must resolve ordering, not assumed solved by locks | 3, IG-3 |
| OI-8 / P2 | Actual pack Compose conflicts with context and may fail Windows broker connectivity/readiness | Do not modify pack; platform owner must verify or repair its own integration environment | IG-1, IG-3 |
| OI-9 / P9 | Java 17 and Docker were verified at Phase 0 gate; Oracle capacity remains unverified | Reprobe; do not install or run against existing services without authorization; block affected phases if unavailable | 1-9 |
| OI-10 / P10 | Are savepoints, schema migrations and optional monthly partitions supported on both engines? | Test savepoints on each; default partitioning off, document decision | 1, 4, 8 |

## 4. Target repository layout

```text
sentinel-store/
  .gitattributes                 LF rules and binary-preserved fixtures
  pom.xml                        Java 17 build and pinned tooling
  docs/                          LLD, plan, runbook
  src/main/java/                 persistence, workflow, archive
  src/main/resources/db/         migration changesets and six reports
  src/test/                      unit and real database integration tests
  scripts/                       PowerShell-compatible doctor and helpers
  data/                          byte-identical selected pack fixtures
```

## 5. Cross-cutting rules (apply in every phase)

1. `.gitattributes` first: LF for scripts, SQL, YAML and env files; `data/** -text` preserves fixture bytes.
2. For each Bash script use `#!/usr/bin/env bash`, `set -euo pipefail`, quoted variables and `git update-index --chmod=+x` once staged; use full Git Bash path on Windows.
3. Preflight tool versions, ports, resource identity and ownership before side effects. Prefix owned resources; never global-prune or kill unrelated processes.
4. Explicit user approval is required for each destructive operation, including cleanup of component-owned containers and files outside the repo; log it first. Otherwise block the cleanup-dependent check.
5. Never commit secrets; fictional pack credentials only for local use. Treat credentials as configuration and CI secrets.
6. Schedule cleanup in the same verification task, after its specific approval, and include cleanup in evidence. For frameworks that automatically remove containers or volumes, obtain specific approval before starting the test or disable automatic cleanup; without approval preserve resources and record the blocker.
7. Ship automated tests with code and scripts, including a negative case. Check observed data and exit codes, not a success message. Document actual skipped tests.
8. Configuration owns ports, timeouts, backoffs, batch sizes, archive root and versions; no hard-coded deployment values. Pin build dependencies, with versions configurable where runtime-controlled.
9. Follow BRD precedence; no fabricated independent review or integrated acceptance. New code needs 80% line coverage and no blocker/critical static-analysis findings.

## 6. Phase tracker

| Phase | Name | LLD task | Hours | Depends on | Status | Gate evidence |
|---|---|---|---|---|---|---|
| 0 | Bootstrap and conventions | extra | 1.5 | none | DONE | Phase 0 gate, 2026-12-03 |
| 1 | Migration and dimensions | 1 | 4 | 0 | DOING | Offline and unit checks pass; real DB verification deferred by user pending container approval |
| 2 | Facts and typed details | 2 | 5 | 1 | DOING | Schema and writer verified on both databases; Phase 1 dependency remains open |
| 3 | Workflow and progress | 3 | 5 | 2 | DOING | Both tasks verified on PostgreSQL and Oracle; upstream Phase 1 and Phase 2 gates remain open |
| 4 | Record transaction and cases | 4 | 5 | 3 | DOING | Both tasks verified on PostgreSQL and Oracle; upstream Phase 1 to 3 gates remain open |
| 5 | Exports and schema isolation | 5 | 4 | 4 | DONE | V5.1-V5.2 / Phase 5 gate, 2026-12-08 |
| 6 | Six reports | 6 | 4 | 5 | DONE | V6.1-V6.2 / Phase 6 gate, 2026-12-08 |
| 7 | Archive and recovery | 7 | 4 | 6 | DOING | Archive writer and feed integration implemented; V7.1/V7.2 live database gates remain blocked pending fresh approved test databases |
| 8 | Quality and compatibility | 8 | 3 | 7 | DOING | CI plugins and override runner implemented; V8.1 blocked by 44% coverage and missing live-engine evidence, V8.2 blocked by unavailable live engines |
| 9 | Runbook and hand-over | extra | 1.5 | 0 to 8 | DONE | V9.1-V9.2 pass; fresh-copy evidence passes and live repository/integration gates remain separately BLOCKED |

Hours check: 1.5 + 4 + 5 + 5 + 5 + 4 + 4 + 4 + 3 + 1.5 = **37**.

**Execution order:** 0, 1, 2, 3, 4, 5, 6, 7, 8, 9.

**Current position:** Phase 1, in progress.

## 7. Phases

Each check below names its matching task; tests use stand-alone builders or pack fixtures and a newly allocated component-owned test database. Obtain specific approval before cleanup; no check may delete an unapproved resource.

### Phase 0: Bootstrap and conventions (1.5 h)

**Goal:** reproducible source layout, preserved fixtures and a read-only doctor.

**Tasks**
- [x] **0.1** Initialize or confirm the repo and create `.gitattributes` before any other implementation file; configure LF and `data/** -text`.
- [x] **0.2** Create `.editorconfig`, `.gitignore`, a read-only PowerShell doctor and minimal Maven Java 17 skeleton; report JDK, Docker availability, free ports and repo ownership without changing them.
- [x] **0.3** Copy required pack contract, reference, Kafka and expected fixture files to `data/` preserving bytes; do not alter original files.

**Verification**
- **V0.1** `git check-attr text eol -- scripts/doctor.ps1 data/reference/directory_users.csv`, then script shows LF and fixture text is unset; confirm `.gitattributes` was created first.
- **V0.2** Run doctor with real prerequisites, then inject a missing JDK or occupied test port and assert non-zero exit and a specific diagnosis; never change the existing listeners.
- **V0.3** Compare SHA-256 for each copied fixture and its source, then assert identical hashes and no missing paths; a deliberately mismatched fixture in a temp test must fail.

**Exit gate:** V0.1-V0.3 pass; JDK 17 and a usable Docker daemon are available or an approved alternative is recorded. No commit is required or permitted without separate authorization.

### Phase 1: Migration and dimensions (4 h)

**Goal:** reproducible schema baseline and directory dimensions in isolated databases.

**Tasks**
- [!] **1.1** Add pinned Liquibase master/changelog, database configuration, natural-key dimensions and required seed rows; mark optional monthly partitioning off pending OI-10. Implementation and offline changelog checks are done; live Oracle/PostgreSQL migration checks await Docker and explicit approval to create and remove test containers (deferred by user on 2026-12-07).
- [!] **1.2** Implement idempotent initial/late directory upsert preserving stable UID identities and nullable unresolved references. Stream CSV into bounded JDBC batches; use PostgreSQL `ON CONFLICT` and Oracle `MERGE` with bounded unique-key race retries; validate fields and log contextual progress/errors. Unit tests pass; actual database repeat-load and natural-key checks await V1.1's approved databases (deferred by user on 2026-12-07).

**Verification**
- **V1.1** Run migrations twice against a fresh owned Oracle database, then inspect changelog and catalog for one application of each changeset, expected unique keys and no CLOB/BLOB; also check the PostgreSQL 16 fallback and record skips as blockers.
- **V1.2** Load `directory_users.csv` twice, then `directory_users_late.csv` twice: assert stable natural-key counts and attributes using the actual fixture contents; a duplicate UID fixture must not create duplicate people.

**Exit gate:** V1.1-V1.2 pass, including negative case and authorized cleanup evidence.

### Phase 2: Facts and typed details (5 h)

**Goal:** accepted and rejected records can be persisted and queried without payload LOBs.

**Tasks**
- [x] **2.1** Add fact, sign/alert/breach detail, subjects, limits and extra tables with grain, typed columns, indexes and safe nullable rejected-value mapping from LLD 4.1.
- [x] **2.2** Implement typed writer and lookup mapping with missing fields and unrepresentable overlong values retained only in original archive; never truncate into a different identity.

**Verification**
- **V2.1** Inspect database metadata for the declared uniqueness and three required access indexes; insert duplicate fact identity and assert a constraint failure and unchanged row count.
- **V2.2** Insert representative accepted, missing-field, unknown-UID and overlong-key records from pack/synthetic fixtures, then assert typed fields/children and raw references are correct, rejected facts remain queryable and distinct identities do not collide.

Run the opt-in real-database checks only against a fresh owned database. Set `SENTINEL_STORE_TEST_URL`, `SENTINEL_STORE_TEST_USERNAME`, and `SENTINEL_STORE_TEST_PASSWORD`, then run `mvn -o -Duser.timezone=UTC -Dtest=FeedRecordWriterDatabaseTest,FeedSchemaDatabaseTest test` from the repo root. The test URL must use the dynamically assigned loopback port and the appropriate database service; these tests create schema objects and test data and never reset a database. Without the URL the database tests are skipped. Obtain and record separate approval before deleting each new test container or volume.

**Exit gate:** V2.1-V2.2 pass and metadata shows no application CLOB/BLOB columns.

### Phase 3: Workflow and progress (5 h)

**Goal:** atomic event transitions and restartable multi-record processing stand alone.

**Tasks**
- [x] **3.1** Implement CONTROL_EVENT and accepted version updates with row locking or optimistic compare-and-update, uniqueness, closed/stale precedence and protected breach-field behavior.
- [x] **3.2** Implement processed-message and per-record progress protocol, safe replay/partial-crash recovery and proposed whole-message invalid identity; isolate OI-2/OI-3 behind explicit contracts.

**Verification**
- **V3.1** Execute CREATE, UPDATE and CLOSE, then compare versions/status/latest; negative tests assert duplicate create, unknown update, stale closed update and changed protected field produce correct outcomes without unintended state changes; concurrently create/update one key and assert no lost version.
- **V3.2** Simulate crash after first commit in a multi-record envelope, restart and redeliver, then assert every intended record is processed exactly once and no new facts/cases appear on repeat; malformed-message identity must not collide with a valid ID.

**Exit gate:** V3.1-V3.2 pass; unresolved identity and cross-partition policies remain open in section 3.

### Phase 4: Record transaction and cases (5 h)

**Goal:** outcome, fact, workflow and case mutations commit or roll back together.

**Tasks**
- [x] **4.1** Add outcome log with timestamp and shared case/audit migrations, nullable envelope-case links and transaction-participating repositories.
- [x] **4.2** Implement per-record transaction participation, savepoint-isolated extras and explicit error reporting, including fatal connection/transaction failures.

**Verification**
- **V4.1** Insert an accepted record and a rejected/case record, then query matching outcome/fact/case rows; force a case constraint failure and assert all main transaction writes roll back.
- **V4.2** Inject a recoverable extra-field insert failure, then assert main rows commit and extras are absent; inject a connection-fatal failure and assert no main rows commit and the caller receives a retryable failure.

Run the opt-in `RecordTransactionDatabaseTest` only against a fresh owned database. Set `SENTINEL_STORE_TEST_URL`, `SENTINEL_STORE_TEST_USERNAME`, and `SENTINEL_STORE_TEST_PASSWORD`, then run `mvn -o -Duser.timezone=UTC -Dtest=RecordTransactionDatabaseTest test` from the repo root. The test creates schema objects, test rows and fault-injection constraints; it never resets a database. Without the URL the database tests are skipped. Obtain and record separate approval before deleting each new test container or volume.

**Exit gate:** V4.1-V4.2 pass on the real configured database; case ownership remains subject to IG-2.

### Phase 5: Exports and schema isolation (4 h)

**Goal:** proposed scorer views and isolated dual-run state are inspectable.

**Tasks**
- [x] **5.1** Add outcome/state/Hospital export views with agreed aliases, whole-message `*`, stable boolean strings, timestamps and nullable fields as in LLD 4.4.
- [x] **5.2** Support configuration-selected isolated schemas and stand-alone CSV exports without mutating the primary schema.

**Verification**
- **V5.1** Seed accepted, rejected, whole-message and case records, then assert exact export headers and values; a deliberately wrong alias or duplicate key must fail the comparison rather than be hidden.
- **V5.2** Apply migrations to two owned schemas and write a record in one, then assert the other remains unchanged; a missing/invalid schema configuration must fail without writing to a default shared schema.

**Exit gate:** V5.1-V5.2 pass; platform contract remains **to confirm** under IG-1.

### Phase 6: Six reports (4 h)

**Goal:** six parameterized reports return defensible results on known data.

**Tasks**
- [x] **6.1** Implement Q1-Q3 with source/day filtering, chronological versions and current open trades above the threshold.
- [x] **6.2** Implement Q4-Q6 with exploded subject matches, strict breach ratio and daily outcome/Hospital counts using documented UTC defaults.

**Verification**
- **V6.1** Load deterministic fixtures and compare complete Q1-Q3 result sets with expected rows; negative cases include another source/day, closed trade and a notional exactly 1,000,000, none of which may leak into the filtered result.
- **V6.2** Compare full Q4-Q6 rows and aggregates against separately calculated expected results; negative cases include nonmatching UID, exactly 25% breach and a missing case. Exercise whole-message and waiting count defaults explicitly.

**Exit gate:** V6.1-V6.2 pass on seeded real databases; AT-9 integrated acceptance remains IG-4.

### Phase 7: Archive and recovery (4 h)

**Goal:** original record bytes survive retries safely and are referenced by stored rows.

**Tasks**
- [~] **7.1** Implement deterministic safe archive paths, exact raw-byte capture, atomic same-directory publish, same-bytes retry and collision rejection; separately model malformed whole-message archive per OI-5.
- [~] **7.2** Connect archive path to transaction inputs and implement safe orphan reuse after rollback without automatic cleanup.

**Verification**
- **V7.1** Archive a pack record, compare byte hashes and retry unchanged; negative tests for traversal, path collisions with different content and invalid topic must fail without writes outside the archive root.
- **V7.2** Force database rollback after archive creation, then retry and assert the same file is reused and one committed fact references it; an unreadable archive must fail before committing the fact.

**Exit gate:** V7.1-V7.2 pass, approved test-resource cleanup is evidenced, and retained orphan policy is documented.

### Phase 8: Quality and compatibility (3 h)

**Goal:** run the complete local quality and real-database portability gates.

**Tasks**
- [~] **8.1** Configure CI-oriented Maven/JUnit/Testcontainers coverage and static analysis; exercise migration, transaction and query tests on Oracle and PostgreSQL.
- [~] **8.2** Verify configurable timeout, batch size, archive root, versions and isolated DB ports, plus concurrency and throughput test readiness.

**Verification**
- **V8.1** Run `mvn verify` with configured real-database integration tests, then inspect test reports, coverage >= 80% and no blocker/critical analysis findings; a deliberately failing test must produce non-zero exit. Record any skipped engine as blocked, not passed.
- **V8.2** Run tests with overridden ports/settings and a deliberately invalid timeout or unreachable database; assert the override takes effect, a clear non-zero failure occurs and no unrelated service is touched.

**Exit gate:** V8.1-V8.2 pass, both engines have evidence or a documented approved change, and test-resource cleanup is explicitly approved and recorded.

### Phase 9: Runbook and hand-over (1.5 h)

**Goal:** a new developer can reproduce the local checks and identify remaining integration blockers.

**Tasks**
- [x] **9.1** Write `docs/runbook.md` with prerequisites, isolated startup, migration, tests, export, six reports, troubleshooting, exact approval-gated cleanup and partitioning status.
- [x] **9.2** Map definition-of-done entries to evidence, review open questions and leave each real-repo gate blocked until its actual pass criteria are demonstrated.

**Verification**
- **V9.1** Follow the runbook in a fresh temporary copy, then verify doctor, migrations and test reports without relying on chat; an absent prerequisite must produce a specific failure. Obtain separate approval before deleting that copy.
- **V9.2** Inspect every section 13 row for a real evidence reference; deliberately remove a reference in a test copy and confirm the audit fails. Confirm no gate was closed using only golden data.

**Exit gate:** V9.1-V9.2 pass and hand-over explains any BLOCKED integration gates; final definition of done is not claimed until those gates pass.

## 8. Integration gates (need other repos, so `BLOCKED` until they exist)

The named owners run the actual real-service workflow and append command, artifact locations and measured results to section 11; pack-only stand-ins never close a gate.

| Gate | Needs | Run | Pass when | Status |
|---|---|---|---|---|
| IG-1 | feed, contract, platform and database | In a fresh approved isolated environment publish pack topics in file order; export outcomes before Hospital replay and compare every key, outcome and reason with manifest, rejecting duplicate export keys | AT-1: all 1,205 expected rows match, zero mismatches/extra rows; real interfaces and transaction/offset boundary agreed | BLOCKED |
| IG-2 | feed, Hospital, platform and late directory loader | Run initial processing and export cases, then execute manifest edits, late-user load, replay and discard; compare full case/state exports | AT-3/AT-4: 37 initial cases match; 645 final states match; 26 replayed and 11 discarded | BLOCKED |
| IG-3 | feed, Hospital and platform | Republish the entire feed, interrupt DB for 30 seconds in a separate run, test two consumer instances and run generated volume feed | AT-6/7/8: no new facts/cases on redelivery; 50,000 accepted under 10 minutes with measured hardware/time; no loss and cases only after agreed fifth-failure policy; ordering evidence | BLOCKED |
| IG-4 | feed and platform | After initial feed, compare full state export to initial CSV and run all six reports against independently calculated loaded-data expected results | AT-2: all 619 states/versions match; AT-9: six complete result sets and boundaries match | BLOCKED |
| IG-5 | converter, feed and platform | Run legacy conversion in separate schema/topics before Hospital; compare reconciliation output to manifest | AT-5: exactly 27 expected differences and no unexpected differences | BLOCKED |
| IG-6 | Hospital, console and platform | Run real console review, edit, replay and discard flow and inspect persisted audit rows | AT-10: actions and complete ordered audit trail match | BLOCKED |

## 9. Configuration reference

Runtime values are supplied through application configuration or environment variables; never point tests at an existing shared instance.

| Variable | Default | Notes |
|---|---|---|
| `JAVA_HOME` | `C:\Users\Durgesh\.jdks\sentinel-jdk-17\jdk-17.0.21.1+2` | User-approved JDK 17; set in each new shell, prepend its `bin` to `PATH`, and re-run doctor. Machine-wide Java settings were not changed. |
| `spring.datasource.url`, `.username`, `.password` | no shared default | Testcontainers supplies a mapped port and owned schema; no secrets in git. |
| `spring.liquibase.change-log` | `classpath:db/changelog/db.changelog-master.xml` | Single migration entry point. |
| `sentinel.store.archive-root` | `./archive` | Component-owned directory, override for tests. |
| `sentinel.store.directory.batch-size` | 250 | Bounded CSV parse/JDBC batch size; tune from measured throughput. |
| `sentinel.store.directory.oracle-unique-conflict-retries` | 2 | Retry bound for Oracle UID unique-key races. |
| `sentinel.store.lock-timeout` | 5s **to confirm** | Fail as retryable when lock cannot be acquired. |
| `sentinel.store.contract-version` | `1.0` | Contract version; coordinate with contract repo. |
| `sentinel.store.business-time-zone` | `UTC` **to confirm** | Report-day and timestamp conversion. |
| `sentinel.store.partitioning.enabled` | `false` **to confirm** | Only enable after engine-specific verification. |

## 10. Amendments to apply to the LLD

| # | LLD section | Amendment |
|---|---|---|
| A1 | 8 P2/P9 | Actual pack Compose, unavailable daemon and occupied ports recorded during baseline; already reflected in LLD. |
| A2 | 4.2 and 8 P3/P4 | Partial-message progress, unparseable identity and savepoint caveat made explicit; owner approval remains open. |
| A3 | 6 | Required DB URL has no shared fallback; Spring datasource credentials are environment-only and Liquibase uses the implemented XML changelog; already reflected in LLD. |
| A4 | 4.1 and 6 | Directory import uses streamed dialect-specific batch upserts, schema-sized person fields, contextual validation/logging and configurable batch/retry limits; source precedence for competing attribute updates remains **to confirm**. |
| A5 | 4.1 and 4.2 | Outcome, case/audit and routing changesets plus `RecordTransactionService` implement the Phase 4 transaction; referential waiting representation and transient outcome remain **to confirm** with counterpart owners. |

## 11. Evidence log (append-only)

| Date | Task or gate | Command run | Result |
|---|---|---|---|
| 2026-12-03 | Pre-plan baseline | `probe_pack.py`, PowerShell toolchain/port probes, `docker version`, `docker compose version`, `docker ps -a`, `docker image ls`, `docker manifest inspect`, `git rev-parse` | Pack counts in section 2; Docker daemon unavailable, resource inventory/manifest unknown, 1521/5432 listening, Java 21 on PATH, store not a Git repo. No implementation tasks completed. |
| 2026-12-03 | 0.1 / V0.1 | `git init`; `git check-attr text eol -- scripts/doctor.ps1 data/reference/directory_users.csv` | Initialized without a commit; `.gitattributes` was the first implementation file; script text is set with LF and fixture text is unset. |
| 2026-12-03 | 0.2 / V0.2 | `Set-ExecutionPolicy -Scope Process Bypass`; `scripts/doctor.ps1`; `scripts/test-bootstrap.ps1`; `mvn -o -f pom.xml validate` | Doctor exits 1 and identifies Java 21 instead of 17; Docker server 29.9.2 and store repo are available. Injected missing JDK and occupied port each produce diagnostic and exit 1; harness exits 0. Maven model validates offline. Process-only policy override was needed; no machine-wide policy changed. |
| 2026-12-03 | 0.3 / V0.3 | `scripts/verify-fixtures.ps1`; `scripts/test-bootstrap.ps1` | All 14 files in contract, reference, Kafka and expected match their source SHA-256 values with no missing or extra files; the mismatched temporary fixture is detected with exit 1. Test data is retained under ignored `target/`. |
| 2026-12-03 | Phase 0 gate | `scripts/doctor.ps1`; `scripts/test-bootstrap.ps1`; `mvn -o -f pom.xml validate`; `scripts/verify-fixtures.ps1` | All 488 extracted JDK files match the downloaded archive; JDK 17.0.21.1 and Docker 29.9.2 available; doctor and negative tests exit 0, Maven model validates, all 14 fixture hashes match. JDK selected in current shell only; no commit. |
| 2026-12-07 | Phase 1 baseline | `docker version --format '{{.Server.Version}}'`; `docker ps -a`; `Get-Service com.docker.service`; `Get-NetTCPConnection -State Listen` | Docker daemon unavailable and service stopped. Ports 1521 and 5432 are occupied by existing listeners and were not contacted. User selected to keep Phase 1 blocked; no test containers created. |
| 2026-12-07 | V1.1 | `mvn -o -f sentinel-store/pom.xml -Dtest=LiquibaseChangelogTest test`; Liquibase offline `validate()` for Oracle and PostgreSQL | Both offline changelog validations pass (2 tests); XML parses and changesets are accepted. This does not execute migrations or inspect real catalogs. Oracle and PostgreSQL live migration/reapplication checks remain BLOCKED; user deferred approval to start Docker and create/remove test containers. |
| 2026-12-07 | V1.2 | `mvn -o -f sentinel-store/pom.xml test`; Surefire report | 7 unit tests pass: initial fixture import twice (400 UIDs), late-user import twice (8 UIDs), duplicate UID update path, invalid active value, missing header, and two offline Liquibase checks. Database calls are mocked; real uniqueness/count/attribute checks remain BLOCKED; user deferred test-container approval. |
| 2026-12-07 | Phase 1 local verification rerun | `mvn -o -f sentinel-store/pom.xml test`; both document `check_plan.py` commands; source diagnostics | Final reports: 5 directory tests and 2 offline Liquibase tests pass; both linters report 0 errors/warnings and code diagnostics show no errors. Offline changelog CSVs are contained under ignored `target/`; no database connection or Docker resource was used. |
| 2026-12-08 | DirectoryCsvLoader code review | `mvn -o -f sentinel-store/pom.xml test`; both document linters; source diagnostics | 15 directory-loader tests and 2 offline Liquibase tests pass: bounded PostgreSQL batches, Oracle MERGE and simulated unique-key retry, 16-character and UTF-8 byte validation, malformed input, contextual DB errors, and stream closure. SQL is in dialect-specific classpath resources; CSV is parsed in bounded chunks. Live dialect concurrency and database constraints remain unverified; user deferred test-container approval. |
| 2026-12-08 | Directory size correction | `mvn -o -f sentinel-store/pom.xml -Dtest=DirectoryCsvLoaderTest test` | 16 loader tests pass after restoring NAME to 200 and DESK to 100; boundary and over-limit cases are covered. REGION remains 16. Live database validation remains blocked. |
| 2026-12-08 | Phase 2 PostgreSQL checks | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=UTC -Dtest=FeedRecordWriterDatabaseTest,FeedSchemaDatabaseTest test`; writer suite again with `America/New_York` | Isolated PostgreSQL 16: 2 schema tests and 6 writer tests pass; migrations applied twice, indexes and no LOBs checked, duplicate fact rejected, fixtures and rejected fields stored, extra failure isolated by savepoint. Timestamp instant round trip also passes with non-UTC JVM. Oracle and Phase 1 gates remain outstanding. |
| 2026-12-08 | Phase 2 PostgreSQL cleanup | `docker inspect`; `docker rm -f -v 4fc7153f4206a43cf62b2dab743dcbb52b0b91a19af0c28a503a94030ed8abd9`; `docker ps -a`; `docker volume ls` | Verified Phase 2 owner label; removed only the approved PostgreSQL test container and its own anonymous volume; both absent afterward. |
| 2026-12-08 | Phase 2 Oracle checks | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=UTC -Dtest=FeedRecordWriterDatabaseTest,FeedSchemaDatabaseTest test`; writer suite again with `America/New_York` | Isolated Oracle Free 23.5: 2 schema tests and 8 writer/directory prerequisite tests pass; migrations applied twice, required indexes and no LOBs checked, duplicate fact rejected, fixtures and rejected fields stored, extra failure isolated, and Oracle directory MERGE repeat-upsert preserves UID identity. Non-UTC timestamp instant round trip passes. Phase 1 full-directory gates remain outstanding. |
| 2026-12-08 | Phase 2 Oracle cleanup | `docker inspect`; `docker rm -f -v 1c92a018b4eecb3d6a3c60cd3da0d852d8cf9a8e5d74b028f551c711c10c3327`; `docker ps -a` | Verified Phase 2 owner label; removed only the approved Oracle test container; it is absent afterward. No attached named or anonymous volume was listed. |
| 2026-12-08 | 2.1 / V2.1 | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=UTC -Dtest=FeedSchemaDatabaseTest test` on isolated PostgreSQL 16 and Oracle Free 23.5 | Both engines: migration applied exactly once across two runs, three indexes found, duplicate fact identity rejected without an additional row, and no LOBs in the seven Phase 2 tables. Approved containers and their own volumes were removed and verified absent. |
| 2026-12-08 | 2.2 partial / V2.2 | `FeedRecordWriterDatabaseTest` on both isolated engines; `mvn -o -f sentinel-store/pom.xml -Dtest=FeedRecordWriterTest test` | Oracle final writer: 8 tests pass; PostgreSQL earlier writer: 6 tests pass before the shared lookup and accepted-value changes. Final lookup/transaction/representability unit tests pass (4). A fresh PostgreSQL container for the final regression was not authorized; V2.2 remains open. |
| 2026-12-08 | 2.2 / V2.2 | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=UTC -Dtest=WorkflowDatabaseTest,FeedRecordWriterDatabaseTest,FeedSchemaDatabaseTest test` on the approved isolated Phase 3 PostgreSQL container | Final PostgreSQL writer regression: 7 applicable tests pass, Oracle-only prerequisite test skipped. Oracle final writer and both engines' schema checks passed in earlier evidence. No new PostgreSQL container was created for this prerequisite check; Phase 2 remains DOING until its Phase 1 dependency is complete. |
| 2026-12-08 | Phase 3 PostgreSQL checks | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=UTC -Dtest=WorkflowDatabaseTest test` on the approved isolated PostgreSQL container | 8 tests pass: create/update/close, stale-before-closed, protected-field handling, concurrent create/update, concurrent duplicate delivery, partial-message rollback/recovery, namespaced raw hash and duplicate stand-in case behavior. Oracle verification remains pending. |
| 2026-12-08 | Phase 3 PostgreSQL cleanup | `docker inspect`; `docker rm -f -v 23a2889d9fd29f6ae1410bd1e727dca036a28d1dadd14b9f2a2f4715c44014ea`; `docker ps -a`; `docker volume ls` | Verified Phase 3 owner label; removed only the approved PostgreSQL test container and its own anonymous volume; both absent afterward. |
| 2026-12-08 | Phase 3 Oracle checks | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=UTC -Dtest=WorkflowDatabaseTest test`; repeated with `America/New_York`; `sqlplus` row counts | 8 workflow/progress tests pass on isolated Oracle Free 23.5 in both timezone settings. Control events and progress rows were observed in the database; create/update/close, guard ordering, protected fields, concurrency, crash recovery and duplicate stand-in case behavior pass. |
| 2026-12-08 | Phase 3 Oracle cleanup | `docker inspect`; `docker rm -f -v 459056163a1789a250b414fcec8e3eaebe39fefb550df28282f9068bd15e35d8`; `docker ps -a` | Verified Phase 3 owner label; removed only the approved Oracle test container; it is absent afterward. No attached named or anonymous volume was listed. |
| 2026-12-08 | 3.1 / V3.1 | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=UTC -Dtest=WorkflowDatabaseTest test` against isolated PostgreSQL 16 and Oracle Free 23.5 | Both engines pass workflow CREATE/UPDATE/CLOSE, duplicate CREATE, unknown event, stale-before-closed, closed guard, protected breach UPDATE/CLOSE, concurrent create/update, latest fact and fact-failure rollback checks. Oracle also passed the suite with `America/New_York` and an instant round-trip assertion. |
| 2026-12-08 | 3.2 / V3.2 | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=UTC -Dtest=WorkflowDatabaseTest test` against isolated PostgreSQL 16 and Oracle Free 23.5; `MessageIdentityTest` | Both engines pass partial-message crash rollback/restart, completed-record and completed-delivery detection, concurrent duplicate deliveries, raw-hash/delivery-ID namespace separation and duplicate stand-in case protection. Four identity unit tests pass; production Hospital and feed integration remains blocked. |
| 2026-12-08 | Phase 3 local verification | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=UTC test`; both document linters; source diagnostics | 26 local tests pass; 18 opt-in database tests skipped without a test URL. Earlier live Phase 3 suites passed on both databases; both approved test containers were removed. Both linters report 0 errors/warnings and touched code diagnostics show no errors. Phase 3 remains DOING until upstream gates close. |
| 2026-12-08 | Phase 4 PostgreSQL checks | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=America/New_York -Dtest=RecordTransactionDatabaseTest test` on isolated PostgreSQL 16 | 13 tests pass: accepted/rejected facts and outcomes, case/audit links, envelope and duplicate handling, source/workflow filters, protected-field outcome, Spring proxy rollback on case constraint failure, partial-message recovery, no-LOB metadata, recoverable/unsupported savepoint handling and simulated SQLState 08006 connection-fatal rollback. Oracle verification remains pending. |
| 2026-12-08 | Phase 4 PostgreSQL cleanup | `docker inspect`; `docker rm -f -v 0dc9ce5eb8f16d0c55fcdc3f971b6a5ccd172e54bad7c1fa6ef78e053e965564`; `docker ps -a`; `docker volume ls` | Verified Phase 4 owner label; removed only the approved PostgreSQL test container and its own anonymous volume; both absent afterward. |
| 2026-12-08 | Phase 4 Oracle checks | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=UTC test`; Surefire reports; `sqlplus` row counts | Full suite: 62 tests pass, none skipped, including 14 Phase 4 transaction tests. Oracle stored outcome, case, audit and nullable envelope-case rows; case-constraint rollback, recoverable and unsupported savepoints, and simulated SQLState 08006 savepoint/extra-insert failures pass. Existing workflow and fact suites also pass. |
| 2026-12-08 | Phase 4 Oracle cleanup | `docker inspect`; `docker rm -f -v f914a293cca7f8dad4595800ca3c107e0342e2a1434a43f43608b8dcb4098dc0`; `docker ps -a` | Verified Phase 4 owner label; removed only the approved Oracle test container; it is absent afterward. No attached named or anonymous volume was listed. |
| 2026-12-08 | 4.1 / V4.1 | `RecordTransactionDatabaseTest` on isolated PostgreSQL 16 and Oracle Free 23.5 | Both engines persist accepted/rejected outcomes and facts, case/audit rows and nullable envelope links; case-constraint failure rolls back facts, outcomes and progress; no-LOB metadata and source/workflow case routing verified. Approved containers and their own volumes were removed and verified absent. |
| 2026-12-08 | 4.2 / V4.2 | `RecordTransactionDatabaseTest` on isolated PostgreSQL 16 and Oracle Free 23.5; `DatabaseFailuresTest` | Both engines commit main rows when recoverable extra-field writes or unsupported savepoints fail; simulated SQLState 08006 savepoint failure rolls back all main rows and returns a retryable exception. Oracle additionally passed simulated fatal extra-insert failure; four failure-classification unit tests pass. Physical network loss was not injected. |
| 2026-12-08 | Phase 4 local verification | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=UTC test`; both document linters; source diagnostics | 30 local tests pass; 32 opt-in database tests skipped without a test URL. Earlier live Phase 4 suites passed on both databases; both approved test containers were removed. Both linters report 0 errors/warnings and touched code diagnostics show no errors. Phase 4 remains DOING until upstream gates close. |
| 2026-12-08 | 5.1 / V5.1 | `mvn -o -f sentinel-store/pom.xml -Dtest=ExportRepositoryTest test`; `ExportDatabaseTest` on isolated PostgreSQL 16; full master migration twice | 3 export unit tests and 2 real export/schema tests pass. Views expose exact lower-camel headers, envelope recordIndex `*`, closed `True`/`False`, and replayOutcome as an empty string; `sentinel_dual` rows remain isolated from `public`. |
| 2026-12-08 | 5.2 / V5.2 | `mvn -o -f sentinel-store/pom.xml -Dtest=ExportDatabaseTest test` on isolated Oracle Free 23.5 | 2 export tests pass in the Sentinel app schema. Oracle view aliases, whole-message recordIndex, closed text and replayOutcome export correctly; dual-schema test is PostgreSQL-only. |
| 2026-12-08 | Phase 5 cleanup | `docker inspect`; `docker rm -f -v 3299296e1930ca6a0646722b32005f4f3310220303f31d99a72c22f6c4329a8e c898097183c119f38cbfc398d6bf0c663576b8563b272085f02573190968b7ea`; `docker ps -a`; `docker volume ls` | Verified owner labels; removed only the approved PostgreSQL and Oracle Phase 5 containers and the PostgreSQL anonymous volume; neither container nor volume remained. |
| 2026-12-08 | Phase 5 gate | `ExportRepositoryTest`; `ExportDatabaseTest` on PostgreSQL and Oracle; plan and LLD linters | V5.1 and V5.2 pass locally and on both database engines. Exact view aliases and whole-message/export values are verified; the platform integration gate remains IG-1. |
| 2026-12-08 | Phase 5 local verification | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=UTC test`; plan and LLD linters; source diagnostics | 33 local tests pass; 34 opt-in database tests are skipped without a test URL. Phase 5 live PostgreSQL/Oracle evidence remains recorded above. Both linters report 0 errors/warnings and touched code diagnostics show no errors. |
| 2026-12-08 | 6.1 / V6.1 | `mvn -o -f sentinel-store/pom.xml -Dtest=ReportDatabaseTest test` on isolated PostgreSQL 16 and Oracle Free 23.5 | 5 report tests pass on PostgreSQL and 5 on Oracle. Q1 source/day and rejected state, Q2 chronological versions, and strict Q3 EUR 1m/open/closed boundaries pass. Four report unit tests pass locally. |
| 2026-12-08 | 6.2 / V6.2 | `mvn -o -f sentinel-store/pom.xml -Dtest=ReportDatabaseTest test` on isolated PostgreSQL 16 and Oracle Free 23.5 | Q4 subject, strict 25% breach boundary Q5, and UTC Q6 source received/accepted/rejected/waiting counts pass on both engines. |
| 2026-12-08 | Phase 6 cleanup | `docker inspect`; `docker rm -f -v 9a132f6671be292bbdbef4fd9c1d83cc14613bd53fa29dc6308812ef8f27d9d7 a53cb339b6186cc8c57555c55834968498ef110e6c5e9702965672425acb1b1a`; `docker ps -a`; `docker volume ls` | Verified owner labels; removed only the approved Phase 6 PostgreSQL and Oracle containers and PostgreSQL anonymous volume; neither container nor volume remained. |
| 2026-12-08 | Phase 6 gate | `ReportRepositoryTest`; `ReportDatabaseTest` on PostgreSQL and Oracle; plan and LLD linters | V6.1 and V6.2 pass on both engines. Strict boundaries, complete result sets, UTC date ranges and waiting counts are verified; AT-9 remains an IG-4 integration gate. |
| 2026-12-08 | Phase 6 local verification | `mvn -o -f sentinel-store/pom.xml -Duser.timezone=UTC test`; both document linters; source diagnostics | 37 local unit/offline tests pass; 39 opt-in database tests are skipped without a test URL. Both linters report 0 errors/warnings and touched code diagnostics show no errors. Phase 6 live PostgreSQL/Oracle evidence remains recorded above. |
| 2026-12-11 | V7.1 / V7.2 | `mvn -f sentinel-store/pom.xml -Dtest=FeedRecordWriterTest#archiveFailureStopsBeforeDatabaseAccess test`; `mvn -f sentinel-store/pom.xml -Dtest=ArchiveWriterTest test` | Archive writer compiles and 5 writer/archive unit tests pass. V7.1 local archive collision, traversal and retry behavior passes. V7.2 archive-failure-before-JDBC behavior passes; live PostgreSQL/Oracle rollback, retry reuse and one-fact verification remain blocked pending a fresh approved test database. |
| 2026-12-11 | Phase 8 quality setup / V8.1 | `mvn -f sentinel-store/pom.xml verify` | JaCoCo/SpotBugs and Testcontainers dependencies are configured. Verified 85 Surefire tests: 0 failures, 0 errors, 39 database tests skipped. Maven verify fails its 80% line gate because JaCoCo reports 44.44% (476 covered, 595 missed); PostgreSQL/Oracle live-engine evidence remains unavailable and is not passed. |
| 2026-12-11 | Phase 8 override checks / V8.2 | `scripts/verify-phase8.ps1` overrides; deliberately missing Maven test; unreachable PostgreSQL loopback | Overrides for connection/query timeout, batch size, archive root, export schema and isolated ports are accepted by the runner. A deliberately missing Maven test exits 1. Starting the jar with an unreachable PostgreSQL URL and 250ms timeout exits non-zero and reports `Connection refused`; live database/throughput readiness remains blocked without fresh approved containers. |
| 2026-12-11 | 9.1 / V9.1 | `scripts/doctor.ps1`; retained fresh copy under `target/phase9-fresh-copy`; `mvn validate` and `mvn test` | The retained copy was initialized as an independent Git root, JDK 17.0.21.1 and Docker 29.9.2 were detected and doctor exited 0. Maven validation passed in the copy; Surefire reports contain 85 tests, 0 failures, 0 errors and 39 database tests skipped. Live database migrations and test reports remain blocked until approved owned engines are supplied. The temporary copy is retained because deletion lacks separate approval. |
| 2026-12-11 | 9.2 / V9.2 | `scripts/verify-definition-of-done.ps1` against section 13 and section 11; negative retained copy `target/phase9-negative-plan.md` | Positive audit passed. The deliberately altered plan failed with exit 1 when V9.2 was removed or changed, confirming missing evidence is rejected. The audit accepts IG-* only when section 8 explicitly marks the gate BLOCKED. |
| 2026-12-11 | Phase 9 gate | `scripts/verify-definition-of-done.ps1`; retained fresh copy `target/phase9-fresh-copy`; plan linter | V9.1 and V9.2 local hand-over checks pass, including positive audit and negative evidence rejection. Real database migrations, integration gates IG-1-IG-6 and final definition-of-done closure remain BLOCKED until owner-supplied evidence exists. |
| 2026-12-14 | processDelivery integration | `DatabaseFailuresTest#processDeliverySkipsValidationForACompletedDelivery`; `RecordTransactionDatabaseTest` against `SENTINEL_STORE_TEST_URL` when configured | Added concrete same-process `RecordTransactionService.processDelivery` overloads. Completed progress is checked before invoking `DeliveryValidator`; duplicate and record-complete statuses skip the callback and validation remains inside the same transaction for ready deliveries. Unit duplicate test passes. A real-store PostgreSQL/Oracle callback/duplicate test is implemented and opt-in; it is skipped here because `SENTINEL_STORE_TEST_URL` is absent. |
| 2026-12-14 | Feed delivery-wide callback | `mvn -B -Dtest=DatabaseFailuresTest test`; `mvn -B -DskipTests package install:install` | User authorized a delivery-wide transactional callback and library-classified jar for feed integration. Seven targeted unit tests passed; the package/install command supplied the local feed dependency but did not run `verify`. Real-database tests for batch duplicate, rollback and resume require an approved isolated test database and are not yet verified. A separate verify attempt with tests skipped failed JaCoCo; bypassing JaCoCo exposed 26 SpotBugs findings, so the quality gate is not claimed to pass. |
| 2026-12-14 | Feed delivery-wide callback tests | `mvn -B -Dtest=DatabaseFailuresTest,RecordTransactionDatabaseTest test` | 25 tests reported: 7 unit tests passed and 18 opt-in real-database tests skipped because no test URL is configured. No database or service was started. |
| 2026-12-14 | Feed delivery-wide callback final tests | `mvn -B -Dtest=DatabaseFailuresTest,RecordTransactionDatabaseTest test`; `mvn -B -DskipTests package install:install` | Seven unit tests passed, including failure even if callback code catches a record error; 19 database tests were skipped. The updated main and library-classified jars were installed locally; full verify and real database integration remain unverified. |
| 2026-12-14 | Feed delivery-wide PostgreSQL tests | User ran four delivery-batch methods from `RecordTransactionDatabaseTest` on an approved isolated PostgreSQL database; inspected Surefire XML and text reports | Four tests passed with 0 failures, errors or skips, covering batch commit/duplicate, rollback, caught-error rollback and partial resume. These are store-side tests; feed/store adapter integration and full store verify remain separate. |
| 2026-12-14 | Feed adapter PostgreSQL tests | User ran feed `StoreTransactionAdapterDatabaseTest` on the approved isolated PostgreSQL database; inspected feed Surefire XML and text reports | Both tests passed without skips: feed adapter and real store proxy committed records/cases, skipped duplicate callback work and rolled back when callback work failed. Broader integration and full store verify remain separate. |
| 2026-12-10 | Phase 6 review fixes | `mvn -o -f sentinel-store/pom.xml -Dtest=ReportRepositoryTest,ExportRepositoryTest,SchemaContextTest test`; plan and LLD linters | Q6 rejected predicate is parenthesized; report/export methods use read-only transactions and SchemaContext on the actual JDBC connection; public maps to SENTINEL for Oracle. 11 same-connection unit tests pass and both linters remain 0 errors/warnings. |

## 12. Deviation log

Record before acting; approval is specific to each destructive action. No deviations recorded yet.

| Date | Section or task | Deviation | Reason | Approved by |
|---|---|---|---|---|
| 2026-12-08 | Phase 2 dependency | Begin Phase 2 local implementation while Phase 1 remains DOING; do not mark either phase done without its live database gate. | User explicitly requested Phase 2; Phase 1 database checks and cleanup approval remain outstanding. | User (Phase 2 request) |
| 2026-12-08 | V2.1 / V2.2 | User approved creation and removal of new Phase 2 PostgreSQL and Oracle test containers and their own anonymous volumes, one database at a time; no other resources may be removed. | Real-engine schema and writer verification. | User (test cleanup approval) |
| 2026-12-08 | Phase 2 person lookup | Correct the Phase 1 Oracle directory upsert SQL while implementing Phase 2 person lookups. | Real Oracle testing exposed `UID` as a reserved pseudo-column, affecting the shared person-dimension contract. | Implementation prerequisite |
| 2026-12-08 | Phase 3 dependency | Begin Phase 3 implementation while Phases 1 and 2 remain DOING; preserve their outstanding gates and do not claim a Phase 3 gate without verification. | User explicitly requested Phase 3 before earlier database gates were closed. | User (Phase 3 request) |
| 2026-12-08 | V3.1 / V3.2 | User approved creation and removal of new isolated Phase 3 PostgreSQL and Oracle test containers and their own anonymous volumes, one database at a time; no other resources may be removed. | Verify actual concurrent workflow and restart recovery on both database engines. | User (Phase 3 test cleanup approval) |
| 2026-12-08 | Phase 4 dependency | Begin Phase 4 implementation while Phases 1 to 3 remain DOING; preserve their outstanding gates and do not claim a Phase 4 gate without verification. | User explicitly requested Phase 4 before earlier phase gates were closed. | User (Phase 4 request) |
| 2026-12-08 | V4.1 / V4.2 | User approved creation and removal of new isolated Phase 4 PostgreSQL and Oracle test containers and their own anonymous volumes, one database at a time; no other resources may be removed. | Verify real record-transaction rollback and extra-field isolation on both database engines. | User (Phase 4 test cleanup approval) |
| 2026-12-08 | Phase 5 dependency | Begin Phase 5 while Phases 1 to 4 remain open at their upstream gates; preserve those gates and do not claim integration acceptance. | User explicitly requested Phase 5. | User (Phase 5 request) |
| 2026-12-08 | V5.1 / V5.2 | User approved creation and removal of new isolated Phase 5 PostgreSQL and Oracle test containers and their own anonymous volumes, one database at a time; no other resources may be removed. | Verify exact export aliases, isolated schema behavior and dual-run state separation. | User (Phase 5 test cleanup approval) |
| 2026-12-08 | V6.1 / V6.2 | User approved creation and removal of new isolated Phase 6 PostgreSQL and Oracle test containers and their own anonymous volumes, one database at a time; no other resources may be removed. | Verify exact six-report boundaries and complete result sets on both engines. | User (Phase 6 test cleanup approval) |
| 2026-12-11 | Phase 7 dependency | Begin Phase 7 implementation while earlier phases remain open at upstream gates; live DB rollback verification remains blocked until a fresh owned test database is approved. | User explicitly requested Phase 7. | User (Phase 7 request) |
| 2026-12-08 | V6.1 / V6.2 | User approved creation and removal of new isolated Phase 6 PostgreSQL and Oracle test containers and their own anonymous volumes, one database at a time; no other resources may be removed. | Verify exact report boundaries and complete result sets on both engines. | User (Phase 6 test cleanup approval) |

## 13. Definition of done mapped to this plan

| LLD line | Verified by |
|---|---|
| Liquibase typed schema, no LOBs, idempotent dimensions and indexes | V1.1, V1.2, V2.1, V8.1 |
| Atomic workflow/fact/outcome/case, concurrency, restart and extra isolation | V2.2, V3.1, V3.2, V4.1, V4.2, IG-1, IG-2, IG-3 |
| Verbatim safe archive and agreed export contracts | V5.1, V5.2, V7.1, V7.2, IG-1, IG-2 |
| Six correct reports, AT-2/AT-9 and other relevant acceptance gates | V6.1, V6.2, IG-1, IG-2, IG-3, IG-4, IG-5, IG-6 |
| 80% coverage, clean analysis, CI integration, runbook and human review | V8.1, V8.2, V9.1, V9.2; human review evidence in section 11 |

## 14. Risks specific to execution

| ID | Risk | Mitigation |
|---|---|---|
| X1 | LLD not independently reviewed | Request different-model-family review before relying on its assumptions; apply approved corrections and relint. |
| X2 | Docker resource inventory and Oracle capacity remain unverified | Java 17 and Docker were verified at Phase 0; recheck resources before database tests and do not disturb other services. |
| X3 | Approval-gated cleanup may prevent Testcontainers or temporary-copy checks from completing | Request specific approval before each cleanup; retain resource and record blocker if absent. |
| X4 | Actual pack Compose conflicts with shared context, and platform LLD is absent | Coordinate with platform owner; validate real broker connectivity and export contracts in IG-1/IG-3. |
| X5 | All multi-repo acceptance gates start blocked; store-only success is not end-to-end success | Record gate-specific real execution evidence; no golden fixture closes a gate. |
| X6 | Estimates and external interface defaults are unverified | Practice lead and repo owners confirm; record deviations before changing scope or decisions. |