[CmdletBinding(SupportsShouldProcess = $true)]
param(
    [ValidateSet('Desktop', 'Service')]
    [string]$Mode = 'Desktop',

    [string]$InstallDir = (Join-Path $env:LOCALAPPDATA 'stt-hub'),
    [string]$WorkerId = 'w1',
    [string]$ServiceName = 'stt-hub-worker',
    [string]$StartupDir = ([Environment]::GetFolderPath('Startup')),

    [switch]$Purge,
    [switch]$NoStop,
    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Write-Step {
    param([string]$Message)
    Write-Host "==> $Message" -ForegroundColor Cyan
}

function Write-Note {
    param([string]$Message)
    Write-Host "    $Message" -ForegroundColor DarkGray
}

function Fail {
    param([string]$Message)
    throw "stt-hub uninstall: $Message"
}

function Remove-PathSafe {
    param([string]$Path)
    $item = Get-Item -LiteralPath $Path -Force -ErrorAction SilentlyContinue
    if (-not $item) {
        return
    }
    if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) {
        & cmd.exe /c rmdir "`"$Path`""
    }
    else {
        Remove-Item -LiteralPath $Path -Recurse -Force
    }
}

function Invoke-RemoveStep {
    param([string]$Name, [scriptblock]$Action)
    Write-Step $Name
    if ($DryRun) {
        Write-Note '(dry-run: not executed)'
        return
    }
    & $Action
}

if ([Environment]::OSVersion.Platform -ne [PlatformID]::Win32NT) {
    Fail 'this uninstaller only supports Windows'
}
if (-not (Test-Path -LiteralPath $InstallDir -PathType Container)) {
    Write-Step 'nothing to do'
    Write-Note "$InstallDir does not exist"
    return
}

$venvPython = Join-Path $InstallDir 'venv\Scripts\python.exe'
$statePath = Join-Path (Join-Path $env:LOCALAPPDATA 'stt-hub') "$WorkerId.json"

if (-not $NoStop) {
    Invoke-RemoveStep 'stop Agent' {
        if ((Test-Path -LiteralPath $venvPython -PathType Leaf) -and (Test-Path -LiteralPath $statePath -PathType Leaf)) {
            try {
                & $venvPython -m stt_hub.worker.tray $statePath stop | Out-Null
                Start-Sleep -Seconds 2
            }
            catch {
                Write-Note "Agent stop request failed: $($_.Exception.Message)"
            }
        }
        else {
            Write-Note 'Agent state or venv not present; skipping stop request'
        }
    }
}

if ($Mode -eq 'Desktop') {
    Invoke-RemoveStep 'remove Startup shortcuts' {
        $startup = $StartupDir
        foreach ($name in @('stt-hub Worker.lnk', 'stt-hub Tray.lnk')) {
            $path = Join-Path $startup $name
            if (Test-Path -LiteralPath $path) {
                Remove-Item -LiteralPath $path -Force
                Write-Note "removed $path"
            }
        }
    }
}
else {
    Invoke-RemoveStep 'remove service' {
        $serviceExe = Join-Path $InstallDir "winsw\$ServiceName.exe"
        $service = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
        if ($serviceExe -and (Test-Path -LiteralPath $serviceExe -PathType Leaf)) {
            & $serviceExe stop | Out-Null
            & $serviceExe uninstall | Out-Null
            Write-Note "removed service $ServiceName"
        }
        elseif ($service) {
            & sc.exe stop $ServiceName | Out-Null
            & sc.exe delete $ServiceName | Out-Null
            Write-Note "deleted service $ServiceName with sc.exe"
        }
        else {
            Write-Note 'service not found'
        }
    }
}

Invoke-RemoveStep 'remove runtime and secrets' {
    foreach ($name in @('worker.env', 'run-worker.cmd', 'venv', 'winsw')) {
        $path = Join-Path $InstallDir $name
        if (Test-Path -LiteralPath $path) {
            Remove-PathSafe $path
            Write-Note "removed $path"
        }
    }
}

if ($Purge) {
    Invoke-RemoveStep 'purge install directory' {
        Remove-PathSafe $InstallDir
        Write-Note "removed $InstallDir"
    }
    Write-Note 'Model caches outside the install directory were not removed.'
}
else {
    Write-Note "kept data, state and logs under $InstallDir"
    Write-Note 'Run again with -Purge to remove the whole install directory.'
}

Write-Step 'done'
