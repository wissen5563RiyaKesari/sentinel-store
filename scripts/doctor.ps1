param(
    [string]$JavaHome = $env:JAVA_HOME,
    [int[]]$Ports = @()
)

$ErrorActionPreference = 'Stop'
$repositoryRoot = [System.IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..')).TrimEnd('\', '/')
$problems = 0

function Report-Problem([string]$Message) {
    Write-Output "ERROR: $Message"
    $script:problems++
}

if ($JavaHome) {
    $java = Join-Path $JavaHome 'bin\java.exe'
    $javac = Join-Path $JavaHome 'bin\javac.exe'
} else {
    $javaCommand = Get-Command java.exe -ErrorAction SilentlyContinue
    $javacCommand = Get-Command javac.exe -ErrorAction SilentlyContinue
    $java = if ($javaCommand) { $javaCommand.Source } else { '' }
    $javac = if ($javacCommand) { $javacCommand.Source } else { '' }
}

if (-not $java -or -not $javac -or -not (Test-Path -LiteralPath $java -PathType Leaf) -or -not (Test-Path -LiteralPath $javac -PathType Leaf)) {
    Report-Problem "JDK 17 not found at selected JAVA_HOME '$JavaHome' or on PATH."
} else {
    $javacVersion = & $javac -version 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0 -or $javacVersion -notmatch '^javac 17(?:\.|\s|$)') {
        Report-Problem "JDK 17 required; selected compiler reports $($javacVersion.Trim())."
    } else {
        Write-Output "JDK: $($javacVersion.Trim()) ($javac)"
    }
}

$maven = Get-Command mvn.cmd -ErrorAction SilentlyContinue
if (-not $maven) {
    Report-Problem 'Maven not found on PATH.'
} else {
    Write-Output "Maven: $($maven.Source)"
}

$docker = Get-Command docker.exe -ErrorAction SilentlyContinue
if (-not $docker) {
    Report-Problem 'Docker not found on PATH.'
} else {
    $oldErrorPreference = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $dockerVersion = & $docker.Source version --format '{{.Server.Version}}' 2>&1
        $dockerExit = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $oldErrorPreference
    }
    if ($dockerExit -ne 0 -or -not $dockerVersion) {
        Report-Problem 'Docker daemon is unavailable.'
    } else {
        Write-Output "Docker server: $dockerVersion"
    }
}

$git = Get-Command git.exe -ErrorAction SilentlyContinue
if (-not $git) {
    Report-Problem 'Git not found on PATH.'
} else {
    $oldErrorPreference = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try {
        $gitRoot = & $git.Source -C $repositoryRoot rev-parse --show-toplevel 2>&1
        $gitExit = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $oldErrorPreference
    }
    if ($gitExit -ne 0 -or [System.IO.Path]::GetFullPath([string]$gitRoot).TrimEnd('\', '/') -ine $repositoryRoot) {
        Report-Problem "Repository root is not the store directory: $repositoryRoot."
    } else {
        Write-Output "Repository: $repositoryRoot"
    }
}

$listeningPorts = [System.Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners().Port
foreach ($port in $Ports) {
    if ($port -lt 1 -or $port -gt 65535) {
        Report-Problem "Invalid TCP port: $port."
    } elseif ($port -in $listeningPorts) {
        Report-Problem "TCP port $port is already listening."
    } else {
        Write-Output "TCP port $port is not listening."
    }
}
if ($Ports.Count -eq 0) {
    Write-Output 'Ports: no fixed ports requested; recheck dynamically assigned ports before use.'
}

if ($problems -gt 0) { exit 1 }
exit 0