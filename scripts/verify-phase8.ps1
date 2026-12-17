param(
    [int]$ConnectionTimeoutMs = 30000,
    [int]$QueryTimeoutSeconds = 30,
    [int]$DirectoryBatchSize = 17,
    [string]$ArchiveRoot = "target/phase8-archive",
    [string]$ExportSchema = "phase8_export",
    [int]$PostgresPort = 15432,
    [int]$OraclePort = 11521,
    [switch]$RunNegativeMavenTest,
    [switch]$RunUnreachableDatabaseTest
)

$ErrorActionPreference = 'Stop'
$repositoryRoot = [System.IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$pom = Join-Path $repositoryRoot 'pom.xml'

if ($ConnectionTimeoutMs -lt 1) { throw 'ConnectionTimeoutMs must be positive.' }
if ($QueryTimeoutSeconds -lt 1) { throw 'QueryTimeoutSeconds must be positive.' }
if ($DirectoryBatchSize -lt 1) { throw 'DirectoryBatchSize must be positive.' }
if ($PostgresPort -lt 1 -or $PostgresPort -gt 65535) { throw 'Invalid PostgreSQL port.' }
if ($OraclePort -lt 1 -or $OraclePort -gt 65535) { throw 'Invalid Oracle port.' }

$env:SENTINEL_STORE_CONNECTION_TIMEOUT_MS = "$ConnectionTimeoutMs"
$env:SENTINEL_STORE_QUERY_TIMEOUT_SECONDS = "$QueryTimeoutSeconds"
$env:SENTINEL_STORE_DIRECTORY_BATCH_SIZE = "$DirectoryBatchSize"
$env:SENTINEL_STORE_ARCHIVE_ROOT = $ArchiveRoot
$env:SENTINEL_STORE_EXPORT_SCHEMA = $ExportSchema

Push-Location $repositoryRoot
try {
    Write-Output "Phase 8 overrides: timeout=${ConnectionTimeoutMs}ms/${QueryTimeoutSeconds}s batch=$DirectoryBatchSize archive=$ArchiveRoot schema=$ExportSchema ports=$PostgresPort/$OraclePort"

    & mvn -q '-f' $pom verify
    if ($LASTEXITCODE -ne 0) { throw "mvn verify failed with exit $LASTEXITCODE." }

    if ($RunNegativeMavenTest) {
        & mvn -q '-f' $pom '-Dtest=Phase8DeliberatelyMissingTest' test
        $negativeExit = $LASTEXITCODE
        if ($negativeExit -eq 0) { throw 'Deliberately missing Maven test unexpectedly passed.' }
        Write-Output "Negative Maven test: exit $negativeExit."
    }

    if ($RunUnreachableDatabaseTest) {
        $listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, 0)
        $listener.Start()
        $unreachablePort = $listener.LocalEndpoint.Port
        $listener.Stop()
        $env:SENTINEL_STORE_DB_URL = "jdbc:postgresql://127.0.0.1:$unreachablePort/sentinel_phase8"
        $env:SENTINEL_STORE_DB_USERNAME = 'sentinel_phase8'
        $env:SENTINEL_STORE_DB_PASSWORD = 'sentinel_phase8'
        $env:SENTINEL_STORE_CONNECTION_TIMEOUT_MS = '250'
        $jar = Join-Path $repositoryRoot 'target\sentinel-store-0.1.0-SNAPSHOT.jar'
        & java '-jar' $jar '--spring.main.web-application-type=none' 2>&1 | Out-String
        $unreachableExit = $LASTEXITCODE
        if ($unreachableExit -eq 0) { throw 'Unreachable database unexpectedly started successfully.' }
        Write-Output "Unreachable database: exit $unreachableExit with 250ms connection timeout."
    }

    Write-Output 'Phase 8 local verify passed.'
} finally {
    Pop-Location
}
