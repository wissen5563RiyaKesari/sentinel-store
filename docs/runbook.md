# Sentinel Store Runbook

## Prerequisites

- Windows PowerShell 5.1 or later.
- JDK 17.0.21.1 selected for the shell.
- Maven 3.9 or later.
- Docker daemon only for isolated PostgreSQL/Oracle tests.
- The database test URL must point to a freshly owned disposable database.
- Never run database tests against an existing shared service or use a production credential.

Set the approved JDK for the current shell:

```powershell
$env:JAVA_HOME='C:\Users\Durgesh\.jdks\sentinel-jdk-17\jdk-17.0.21.1+2'
$env:Path="$env:JAVA_HOME\bin;$env:Path"
```

Check the environment:

```powershell
Set-ExecutionPolicy -Scope Process Bypass
.\scripts\doctor.ps1 -Ports 5432,1521
```

The doctor exits `1` when JDK 17, Docker, the repository location or requested ports are unavailable. A missing JDK or occupied port is reported specifically. Do not disturb an existing listener.

## Fresh local verification

From the repository root:

```powershell
mvn -o -f pom.xml validate
mvn -f pom.xml test
mvn -f pom.xml verify
py -3 C:\Users\Durgesh\.copilot\skills\sentinel-component-delivery\scripts\check_plan.py plan docs\IMPLEMENTATION_PLAN_sentinel-store.md
.\scripts\verify-phase8.ps1 -RunNegativeMavenTest
```

The local suite is complete only when Surefire reports have zero failures and zero errors. Database classes using `SENTINEL_STORE_TEST_URL` are skipped without that environment variable. A skipped database test is blocked evidence, not a pass.

`mvn verify` enforces JaCoCo line coverage at 80% and SpotBugs checks. Current coverage must be inspected in `target/site/jacoco/`; a verify failure for coverage is a real gate failure.

## Migration checks

Migration changes are in `src/main/resources/db/changelog/db.changelog-master.xml`.

```powershell
mvn -f pom.xml -Dtest=LiquibaseChangelogTest test
mvn -f pom.xml -Dtest=FeedSchemaDatabaseTest test
```

`FeedSchemaDatabaseTest` requires `SENTINEL_STORE_TEST_URL`. Configure credentials only in the shell:

```powershell
$env:SENTINEL_STORE_TEST_URL='jdbc:postgresql://127.0.0.1:5432/sentinel_phase_test'
$env:SENTINEL_STORE_TEST_USERNAME='sentinel_test'
$env:SENTINEL_STORE_TEST_PASSWORD='sentinel_test'
```

For Oracle, use an owned `jdbc:oracle:thin:@...` URL and the Sentinel application schema. Never switch Oracle to a shared `SYSTEM` or `SYS` account.

Apply migrations repeatedly only to the owned test database. The test suite must verify idempotency, indexes, no LOB columns and duplicate identity rejection.

## Transaction, workflow and report tests

```powershell
mvn -f pom.xml -Duser.timezone=UTC -Dtest=WorkflowDatabaseTest test
mvn -f pom.xml -Duser.timezone=UTC -Dtest=RecordTransactionDatabaseTest test
mvn -f pom.xml -Dtest=ExportDatabaseTest test
mvn -f pom.xml -Dtest=ReportDatabaseTest test
```

Run each suite against only one fresh owned engine at a time. Keep `SENTINEL_STORE_TEST_URL` and credentials on the shell process. Capture Surefire reports and database row counts in `docs/IMPLEMENTATION_PLAN_sentinel-store.md` section 11.

## Configuration overrides

| Setting | Environment variable | Default |
|---|---|---|
| Database URL | `SENTINEL_STORE_DB_URL` | Required |
| Pool size | `SENTINEL_STORE_POOL_SIZE` | `4` |
| Connection timeout ms | `SENTINEL_STORE_CONNECTION_TIMEOUT_MS` | `30000` |
| JDBC query timeout seconds | `SENTINEL_STORE_QUERY_TIMEOUT_SECONDS` | `30` |
| Archive root | `SENTINEL_STORE_ARCHIVE_ROOT` | `./archive` |
| Export schema | `SENTINEL_STORE_EXPORT_SCHEMA` | `public` |
| Directory batch size | `SENTINEL_STORE_DIRECTORY_BATCH_SIZE` | `250` |
| Oracle unique-conflict retries | `SENTINEL_STORE_ORACLE_UNIQUE_CONFLICT_RETRIES` | `2` |

Override test ports and settings with the Phase 8 script:

```powershell
.\scripts\verify-phase8.ps1 `
  -ConnectionTimeoutMs 12000 `
  -QueryTimeoutSeconds 7 `
  -DirectoryBatchSize 17 `
  -ArchiveRoot 'target/phase9-archive' `
  -ExportSchema 'phase9_export' `
  -PostgresPort 15432 `
  -OraclePort 11521
```

The script does not create Docker containers or stop services. To test an unreachable database safely:

```powershell
.\scripts\verify-phase8.ps1 -RunUnreachableDatabaseTest
```

The run must fail clearly and must not touch any port other than its deliberately unreachable loopback endpoint.

## Exports

Export tests compare exact view aliases and replay values. Run:

```powershell
mvn -f pom.xml -Dtest=ExportRepositoryTest test
mvn -f pom.xml -Dtest=ExportDatabaseTest test
```

PostgreSQL export isolation must use an owned export schema. Oracle `public` maps to the `SENTINEL` application schema. Do not treat unit mocks as export acceptance.

## Six reports

Run:

```powershell
mvn -f pom.xml -Dtest=ReportRepositoryTest test
mvn -f pom.xml -Dtest=ReportDatabaseTest test
```

A real-engine report run must cover Q1-Q6, strict boundaries and the independent expected-result data. Skipped report tests remain blocked.

## Archive and recovery

```powershell
mvn -f pom.xml -Dtest=ArchiveWriterTest test
mvn -f pom.xml -Dtest=FeedRecordWriterTest test
```

Archive paths are collision-safe and deterministic under the configured root. Do not add automatic orphan cleanup. A database rollback test must verify that the archive remains, identical retries reuse it, different bytes collide, and exactly one fact references it after commit.

## Partitioning status

Partitioning is disabled and not enabled by default. There is no verified `lock-timeout` setting, contract-version setting or business-time-zone override. Enable or claim these features only after owner-specific verification and a plan amendment.

## Troubleshooting

- **No database tests run:** `SENTINEL_STORE_TEST_URL` is absent. This is a blocker, not a pass.
- **JDK 17 not found:** set `JAVA_HOME` to the approved JDK and restart Maven in that shell.
- **Connection refused:** confirm the owned database URL and that no shared service was targeted.
- **Docker unavailable:** stop and record the blocker; do not create or remove containers.
- **Coverage below 80%:** inspect `target/site/jacoco/jacoco.csv` and add focused tests. Do not weaken the JaCoCo rule.
- **SpotBugs finding:** distinguish blocker/critical findings before proceeding. Fix source defects rather than disabling analysis.
- **Plan lint failure:** update evidence or task markers first, then rerun the linter.
- **Archive collision:** preserve both the existing and incoming bytes and investigate message identity/index/path data; do not overwrite.

## Approval-gated cleanup

Every container, named volume, anonymous volume, temporary database copy and temporary archive is approval-gated. Obtain separate approval naming the exact resource or copy, then record the approval and cleanup command/evidence in section 11.

Until approval exists:

- Leave Docker containers and volumes intact.
- Keep temporary copies under `target/` and record them.
- Do not run `docker rm`, `docker volume rm`, `Remove-Item`, `drop database`, or schema-destructive scripts.
- Do not prune images or containers globally.

## Definition-of-done audit

Run:

```powershell
.\scripts\verify-definition-of-done.ps1
```

The audit scans section 13 of the implementation plan and section 11 evidence rows. It fails if a definition-of-done row has no evidence references or a verification ID is removed. It does not replace real live-engine, integration or human-review evidence.
