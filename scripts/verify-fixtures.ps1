param(
    [string]$SourceRoot = (Join-Path $PSScriptRoot '..\..\sentinel-pack'),
    [string]$DestinationRoot = (Join-Path $PSScriptRoot '..\data')
)

$ErrorActionPreference = 'Stop'
$directories = @('contract', 'reference', 'kafka', 'expected')
$errorsFound = 0
$filesChecked = 0

foreach ($directory in $directories) {
    $sourceDirectory = Join-Path $SourceRoot $directory
    $destinationDirectory = Join-Path $DestinationRoot $directory
    if (-not (Test-Path -LiteralPath $sourceDirectory -PathType Container) -or
        -not (Test-Path -LiteralPath $destinationDirectory -PathType Container)) {
        Write-Output "ERROR: Missing fixture directory: $directory"
        $errorsFound++
        continue
    }

    $sourceDirectory = (Resolve-Path -LiteralPath $sourceDirectory).Path
    $destinationDirectory = (Resolve-Path -LiteralPath $destinationDirectory).Path
    $sourceFiles = @(Get-ChildItem -LiteralPath $sourceDirectory -File -Recurse)
    $destinationFiles = @(Get-ChildItem -LiteralPath $destinationDirectory -File -Recurse)
    foreach ($sourceFile in $sourceFiles) {
        $relativePath = $sourceFile.FullName.Substring($sourceDirectory.Length).TrimStart('\', '/')
        $destinationFile = Join-Path $destinationDirectory $relativePath
        if (-not (Test-Path -LiteralPath $destinationFile -PathType Leaf)) {
            Write-Output "ERROR: Missing fixture: $directory/$relativePath"
            $errorsFound++
        } elseif ((Get-FileHash -LiteralPath $sourceFile.FullName -Algorithm SHA256).Hash -ne
                  (Get-FileHash -LiteralPath $destinationFile -Algorithm SHA256).Hash) {
            Write-Output "ERROR: Fixture hash mismatch: $directory/$relativePath"
            $errorsFound++
        }
        $filesChecked++
    }
    foreach ($destinationFile in $destinationFiles) {
        $relativePath = $destinationFile.FullName.Substring($destinationDirectory.Length).TrimStart('\', '/')
        if (-not (Test-Path -LiteralPath (Join-Path $sourceDirectory $relativePath) -PathType Leaf)) {
            Write-Output "ERROR: Unexpected fixture: $directory/$relativePath"
            $errorsFound++
        }
    }
}

Write-Output "Fixture files checked: $filesChecked; errors: $errorsFound"
if ($errorsFound -gt 0) { exit 1 }
exit 0