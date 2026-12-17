$ErrorActionPreference = 'Stop'
$repositoryRoot = [System.IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$testRoot = Join-Path $repositoryRoot ('target\bootstrap-test-' + [guid]::NewGuid().ToString('N'))
$sourceRoot = Join-Path $testRoot 'source'
$destinationRoot = Join-Path $testRoot 'destination'

$listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, 0)
try {
    $listener.Start()
    $port = $listener.LocalEndpoint.Port
    $missingJava = Join-Path $testRoot 'missing-jdk'
    $doctorOutput = & (Join-Path $PSScriptRoot 'doctor.ps1') -JavaHome $missingJava -Ports $port
    $doctorExit = $LASTEXITCODE
    if ($doctorExit -ne 1 -or ($doctorOutput -join "`n") -notmatch 'JDK 17 not found' -or
        ($doctorOutput -join "`n") -notmatch "TCP port $port is already listening") {
        throw "Doctor negative test failed: $doctorOutput"
    }
    Write-Output "Doctor negative test: missing JDK and occupied TCP port $port reported; exit $doctorExit."
} finally {
    $listener.Stop()
}

foreach ($directory in @('contract', 'reference', 'kafka', 'expected')) {
    [void][System.IO.Directory]::CreateDirectory((Join-Path $sourceRoot $directory))
    [void][System.IO.Directory]::CreateDirectory((Join-Path $destinationRoot $directory))
}
$sourceFile = Join-Path $sourceRoot 'contract\fixture.bin'
$destinationFile = Join-Path $destinationRoot 'contract\fixture.bin'
[System.IO.File]::WriteAllBytes($sourceFile, [byte[]](0, 13, 10, 255))
[System.IO.File]::WriteAllBytes($destinationFile, [byte[]](0, 13, 10, 255))
$matchingOutput = & (Join-Path $PSScriptRoot 'verify-fixtures.ps1') -SourceRoot $sourceRoot -DestinationRoot $destinationRoot
if ($LASTEXITCODE -ne 0) { throw "Matching fixture test failed: $matchingOutput" }
[System.IO.File]::WriteAllBytes($destinationFile, [byte[]](0, 10, 255))
$mismatchOutput = & (Join-Path $PSScriptRoot 'verify-fixtures.ps1') -SourceRoot $sourceRoot -DestinationRoot $destinationRoot
if ($LASTEXITCODE -ne 1 -or ($mismatchOutput -join "`n") -notmatch 'Fixture hash mismatch') {
    throw "Mismatched fixture test failed: $mismatchOutput"
}
Write-Output 'Fixture tests: identical bytes passed; mismatched bytes failed with exit 1.'
Write-Output "Test data retained at $testRoot"
exit 0