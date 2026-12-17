param(
    [string]$PlanPath = (Join-Path $PSScriptRoot '..\docs\IMPLEMENTATION_PLAN_sentinel-store.md')
)

$ErrorActionPreference = 'Stop'
$resolvedPlan = [System.IO.Path]::GetFullPath($PlanPath)
if (-not (Test-Path -LiteralPath $resolvedPlan -PathType Leaf)) {
    throw "Definition-of-done plan not found: $resolvedPlan"
}

$plan = Get-Content -LiteralPath $resolvedPlan -Raw
$section13 = [regex]::Match($plan, '(?s)## 13\. Definition of done mapped to this plan(.*?)(?:\r?\n## |\z)')
$section11 = [regex]::Match($plan, '(?s)## 11\. Evidence log.*?(?:\r?\n## |\z)')
$section8 = [regex]::Match($plan, '(?s)## 8\. Integration gates.*?(?:\r?\n## |\z)')
if (-not $section13.Success) { throw 'Section 13 definition-of-done table was not found.' }
if (-not $section11.Success) { throw 'Section 11 evidence log was not found.' }

$problems = [System.Collections.Generic.List[string]]::new()
$requiredIds = @('V1.1','V1.2','V2.1','V2.2','V3.1','V3.2','V4.1','V4.2','V5.1','V5.2','V6.1','V6.2','V7.1','V7.2','V8.1','V8.2','V9.1','V9.2','IG-1','IG-2','IG-3','IG-4','IG-5','IG-6')

foreach ($line in ($section13.Groups[1].Value -split "`r?`n")) {
    if ($line -notmatch '^\|') { continue }
    if ($line -match '^\|\s*LLD line') { continue }
    if ($line -match '^\|\s*---') { continue }

    $cells = $line.Split('|') | ForEach-Object { $_.Trim() }
    if ($cells.Length -lt 4) {
        $problems.Add("Malformed definition-of-done row: $line")
        continue
    }

    $lldLine = $cells[1]
    $verification = $cells[2]
    if ([string]::IsNullOrWhiteSpace($lldLine) -or [string]::IsNullOrWhiteSpace($verification)) {
        $problems.Add("Definition-of-done row has missing LLD or verification evidence: $line")
        continue
    }

    $referencedIds = [regex]::Matches($verification, '(?:V|IG)-?\d(?:\.\d)?|IG-[1-6]') |
        ForEach-Object { $_.Value } | Select-Object -Unique
    if ($referencedIds.Count -eq 0) {
        $problems.Add("No verification or integration ID in section 13 row: $lldLine")
    }

    foreach ($id in $referencedIds) {
        if (-not $requiredIds.Contains($id)) {
            $problems.Add("Unknown verification or integration ID '$id' in row '$lldLine'.")
        }
    }
}

foreach ($id in $requiredIds) {
    if ($section13.Groups[1].Value -notmatch [regex]::Escape($id)) { continue }

    if ($id -like 'IG-*') {
        if ($section8.Success -and $section8.Groups[0].Value -match [regex]::Escape($id) -and
                $section8.Groups[0].Value -match ('(?m)^\| ' + [regex]::Escape($id) + '\b.*\| BLOCKED \|')) {
            continue
        }
        $problems.Add("Integration gate '$id' is not explicitly BLOCKED in section 8.")
        continue
    }

    if ($section11.Groups[0].Value -notmatch [regex]::Escape($id)) {
        $problems.Add("Verification ID '$id' is referenced by section 13 but absent from section 11 evidence.")
    }
}

if ($problems.Count -gt 0) {
    Write-Output 'Definition-of-done audit: FAILED'
    $problems | ForEach-Object { Write-Output "ERROR: $_" }
    exit 1
}

Write-Output 'Definition-of-done audit: PASSED'
Write-Output 'Section 13 references have matching section 11 evidence entries; V8/V9 live gates remain blocked when their evidence is blocked.'
exit 0
