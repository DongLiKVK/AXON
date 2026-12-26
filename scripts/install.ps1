<#
.SYNOPSIS
    Install AXON Rust (`axon.exe`) from GitHub Releases or a local archive with strict SHA-256 verification.

.DESCRIPTION
    Downloads (or reads via -LocalArchive) the Windows x86_64 zip archive and SHA256SUMS.txt,
    verifies the SHA-256 digest BEFORE extraction, installs axon.exe into ~/.axon-rs/bin (or -InstallDir),
    optionally updates the User PATH, and runs `axon version --json` and `axon doctor --json` self-checks.
    Compatible with Windows PowerShell 5.1 and PowerShell 7+.

.EXAMPLE
    irm https://raw.githubusercontent.com/DongLiKVK/AXON/main/scripts/install.ps1 | iex

.EXAMPLE
    pwsh -File scripts/install.ps1 -Version v0.2.0-rc.1

.EXAMPLE
    pwsh -File scripts/install.ps1 -LocalArchive .\axon-v0.2.0-rc.1-windows-x86_64.zip -InstallDir C:\tmp\axon-test
#>
[CmdletBinding()]
param(
    [string]$Version = "latest",
    [string]$Repo = "DongLiKVK/AXON",
    [string]$InstallDir = "",
    [string]$LocalArchive = "",
    [string]$ChecksumsFile = "",
    [switch]$AddToPath,
    [switch]$NoPathUpdate
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Write-Info {
    param([string]$Message)
    Write-Host "[axon-install] $Message"
}

function Fail-Install {
    param([string]$Message)
    [Console]::Error.WriteLine("[axon-install] ERROR: $Message")
    exit 1
}

function Get-ExpectedSha256 {
    param(
        [string]$SumsPath,
        [string]$ArchiveLeafName
    )
    if (-not (Test-Path -LiteralPath $SumsPath -PathType Leaf)) {
        Fail-Install "SHA256 checksum file not found: $SumsPath"
    }
    $lines = Get-Content -LiteralPath $SumsPath -Encoding UTF8
    foreach ($rawLine in $lines) {
        $line = $rawLine.Trim()
        if (-not $line -or $line.StartsWith("#")) {
            continue
        }
        if ($line -match '^([0-9a-fA-F]{64})\s+\*?(.+)$') {
            $hash = $Matches[1].ToLowerInvariant()
            $entryName = $Matches[2].Trim()
            # Normalize optional leading "./" or directory prefix.
            if ($entryName.StartsWith("./") -or $entryName.StartsWith(".\")) {
                $entryName = $entryName.Substring(2)
            }
            $entryLeaf = Split-Path -Leaf $entryName
            if ([string]::Equals($entryLeaf, $ArchiveLeafName, [System.StringComparison]::OrdinalIgnoreCase)) {
                return $hash
            }
        }
    }
    Fail-Install "No SHA-256 entry matching '$ArchiveLeafName' found in $SumsPath"
}

function Ensure-Tls12 {
    try {
        $tls12 = [Net.SecurityProtocolType]::Tls12
        if (([Net.ServicePointManager]::SecurityProtocol -band $tls12) -eq 0) {
            [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor $tls12
        }
    } catch {
        # Best-effort on older runtimes; PS 7+ negotiates TLS 1.2/1.3 automatically.
    }
}

$defaultInstallDir = Join-Path $HOME ".axon-rs\bin"
$usingDefaultDir = $false
if ([string]::IsNullOrWhiteSpace($InstallDir)) {
    $InstallDir = $defaultInstallDir
    $usingDefaultDir = $true
} else {
    $resolvedDefault = [IO.Path]::GetFullPath($defaultInstallDir).TrimEnd('\', '/')
    $resolvedTarget = [IO.Path]::GetFullPath($InstallDir).TrimEnd('\', '/')
    if ([string]::Equals($resolvedDefault, $resolvedTarget, [System.StringComparison]::OrdinalIgnoreCase)) {
        $usingDefaultDir = $true
    }
}

$isOffline = -not [string]::IsNullOrWhiteSpace($LocalArchive)
$tempRoot = Join-Path ([IO.Path]::GetTempPath()) ("axon-install-" + [Guid]::NewGuid().ToString("N"))

try {
    New-Item -ItemType Directory -Force -Path $tempRoot | Out-Null

    $archivePath = ""
    $sumsPath = ""
    $archiveName = ""

    if ($isOffline) {
        if (-not (Test-Path -LiteralPath $LocalArchive -PathType Leaf)) {
            Fail-Install "Local archive not found: $LocalArchive"
        }
        $archivePath = (Resolve-Path -LiteralPath $LocalArchive).Path
        $archiveName = Split-Path -Leaf $archivePath
        if (-not [string]::IsNullOrWhiteSpace($ChecksumsFile)) {
            if (-not (Test-Path -LiteralPath $ChecksumsFile -PathType Leaf)) {
                Fail-Install "Checksums file not found: $ChecksumsFile"
            }
            $sumsPath = (Resolve-Path -LiteralPath $ChecksumsFile).Path
        } else {
            $sumsPath = Join-Path (Split-Path -Parent $archivePath) "SHA256SUMS.txt"
        }
        Write-Info "Offline mode: using archive $archivePath"
    } else {
        Ensure-Tls12
        $headers = @{ "User-Agent" = "axon-rs-installer" }
        $tag = $Version.Trim()
        if ([string]::Equals($tag, "latest", [System.StringComparison]::OrdinalIgnoreCase)) {
            $apiUrl = "https://api.github.com/repos/$Repo/releases/latest"
            Write-Info "Resolving latest release from $apiUrl ..."
            try {
                $releaseInfo = Invoke-RestMethod -Uri $apiUrl -Headers $headers -UseBasicParsing
            } catch {
                Fail-Install "Failed to query latest release from GitHub API ($apiUrl): $($_.Exception.Message)"
            }
            if (-not $releaseInfo -or -not $releaseInfo.tag_name) {
                Fail-Install "GitHub API response did not include tag_name."
            }
            $tag = [string]$releaseInfo.tag_name
        } elseif (-not $tag.StartsWith("v")) {
            $tag = "v$tag"
        }

        $archiveName = "axon-$tag-windows-x86_64.zip"
        $baseUrl = "https://github.com/$Repo/releases/download/$tag"
        $archiveUrl = "$baseUrl/$archiveName"
        $sumsUrl = "$baseUrl/SHA256SUMS.txt"
        $archivePath = Join-Path $tempRoot $archiveName
        $sumsPath = Join-Path $tempRoot "SHA256SUMS.txt"

        Write-Info "Downloading $archiveUrl ..."
        try {
            Invoke-WebRequest -Uri $archiveUrl -OutFile $archivePath -Headers $headers -UseBasicParsing
        } catch {
            Fail-Install "Failed to download release archive ($archiveUrl): $($_.Exception.Message)"
        }

        Write-Info "Downloading $sumsUrl ..."
        try {
            Invoke-WebRequest -Uri $sumsUrl -OutFile $sumsPath -Headers $headers -UseBasicParsing
        } catch {
            Fail-Install "Failed to download SHA256SUMS.txt ($sumsUrl): $($_.Exception.Message)"
        }
    }

    # Strict SHA-256 verification BEFORE extraction.
    $expectedHash = Get-ExpectedSha256 -SumsPath $sumsPath -ArchiveLeafName $archiveName
    $actualHash = (Get-FileHash -Algorithm SHA256 -LiteralPath $archivePath).Hash.ToLowerInvariant()
    if (-not [string]::Equals($expectedHash, $actualHash, [System.StringComparison]::OrdinalIgnoreCase)) {
        Fail-Install "SHA-256 verification FAILED for $archiveName!`n  Expected: $expectedHash`n  Actual:   $actualHash`nAborting without extracting or modifying $InstallDir."
    }
    Write-Info "SHA-256 verified OK: $actualHash"

    # Extract archive to isolated temp directory.
    $extractDir = Join-Path $tempRoot "extract"
    New-Item -ItemType Directory -Force -Path $extractDir | Out-Null
    Expand-Archive -LiteralPath $archivePath -DestinationPath $extractDir -Force

    $exeCandidate = Get-ChildItem -LiteralPath $extractDir -Filter "axon.exe" -File -Recurse | Select-Object -First 1
    if (-not $exeCandidate) {
        Fail-Install "Archive did not contain axon.exe"
    }

    # Install into destination directory.
    New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
    $installedExe = Join-Path $InstallDir "axon.exe"
    Copy-Item -LiteralPath $exeCandidate.FullName -Destination $installedExe -Force

    foreach ($metaName in @("LICENSE", "TRADEMARK.md", "CHANGELOG.md", "build-identity.json")) {
        $metaFile = Join-Path $exeCandidate.DirectoryName $metaName
        if (Test-Path -LiteralPath $metaFile -PathType Leaf) {
            Copy-Item -LiteralPath $metaFile -Destination (Join-Path $InstallDir $metaName) -Force
        }
    }
    Write-Info "Installed axon.exe to $installedExe"

    # Update User PATH only in safe online default installs or explicit -AddToPath.
    $shouldUpdatePath = $false
    if (-not $NoPathUpdate) {
        if ($AddToPath) {
            $shouldUpdatePath = $true
        } elseif ((-not $isOffline) -and $usingDefaultDir) {
            $shouldUpdatePath = $true
        }
    }

    $normalizedInstall = [IO.Path]::GetFullPath($InstallDir).TrimEnd('\', '/')
    if ($shouldUpdatePath) {
        $userPath = [Environment]::GetEnvironmentVariable("Path", "User")
        if ($null -eq $userPath) { $userPath = "" }
        $entries = @()
        if ($userPath.Length -gt 0) {
            $entries = $userPath -split ";" | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }
        }
        $alreadyPresent = $false
        foreach ($entry in $entries) {
            $trimEntry = $entry.Trim().TrimEnd('\', '/')
            if ([string]::Equals($trimEntry, $normalizedInstall, [System.StringComparison]::OrdinalIgnoreCase)) {
                $alreadyPresent = $true
                break
            }
        }
        if (-not $alreadyPresent) {
            $newUserPath = if ($entries.Count -gt 0) { ($entries -join ";") + ";" + $normalizedInstall } else { $normalizedInstall }
            [Environment]::SetEnvironmentVariable("Path", $newUserPath, "User")
            Write-Info "Added $normalizedInstall to User PATH (restart terminals to pick it up)."
        } else {
            Write-Info "$normalizedInstall is already in User PATH."
        }
    } else {
        Write-Info "Skipped modifying User PATH. To use axon in this shell:"
        Write-Info "  `$env:Path = `"$normalizedInstall;`$env:Path`""
    }

    # Post-install self-check: version --json
    Write-Info "Running self-check: axon version --json"
    $versionOut = & $installedExe version --json
    if ($LASTEXITCODE -ne 0) {
        Fail-Install "Self-check 'axon version --json' failed with exit code $LASTEXITCODE"
    }
    $versionJson = ($versionOut -join "`n") | ConvertFrom-Json
    $shortCommit = if ($versionJson.PSObject.Properties["gitShortCommit"]) { $versionJson.gitShortCommit } else { "unknown" }
    Write-Info ("  version={0} commit={1} target={2} binarySha256={3}" -f $versionJson.version, $shortCommit, $versionJson.target, $versionJson.binarySha256)

    # Post-install self-check: doctor --json
    Write-Info "Running self-check: axon doctor --json"
    $doctorOut = & $installedExe doctor --json
    if ($LASTEXITCODE -ne 0) {
        Fail-Install "Self-check 'axon doctor --json' failed with exit code $LASTEXITCODE"
    }
    $doctorJson = ($doctorOut -join "`n") | ConvertFrom-Json
    $guardOk = if ($doctorJson.PSObject.Properties["l0CommandGuard"]) { $doctorJson.l0CommandGuard.ok } else { "unknown" }
    Write-Info ("  os={0} l0CommandGuard.ok={1}" -f $doctorJson.host.os, $guardOk)

    Write-Info "AXON installation completed and verified."
} finally {
    if (Test-Path -LiteralPath $tempRoot) {
        Remove-Item -LiteralPath $tempRoot -Recurse -Force -ErrorAction SilentlyContinue
    }
}
