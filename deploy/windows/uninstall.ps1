[CmdletBinding(SupportsShouldProcess = $true)]
param(
    [ValidateSet('Desktop', 'Service')]
    [string]$Mode = 'Desktop',

    [string]$InstallDir = (Join-Path $env:LOCALAPPDATA 'stt-hub'),
    [string]$WorkerId = 'w1',
    [string]$ServiceName = 'stt-hub-worker',
    [string]$StartupDir = ([Environment]::GetFolderPath('Startup')),
    [string]$DesktopDir = ([Environment]::GetFolderPath('Desktop')),

    [switch]$Purge,
    [switch]$NoStop,
    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

. (Join-Path $PSScriptRoot 'lifecycle.ps1')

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

$installExists = Test-Path -LiteralPath $InstallDir -PathType Container
$venvPython = Join-Path $InstallDir 'venv\Scripts\python.exe'
if (-not $PSBoundParameters.ContainsKey('WorkerId')) {
    $envFile = Join-Path $InstallDir 'worker.env'
    if (Test-Path -LiteralPath $envFile -PathType Leaf) {
        foreach ($line in Get-Content -LiteralPath $envFile -ErrorAction SilentlyContinue) {
            if ($line -match '^STT_HUB_WORKER_ID=(.+)$') {
                $WorkerId = $Matches[1].Trim()
                break
            }
        }
    }
}
$statePath = Join-Path (Join-Path $env:LOCALAPPDATA 'stt-hub') "$WorkerId.json"

if (-not $NoStop) {
    Invoke-RemoveStep 'stop Agent' {
        if (
            $installExists -and
            (Test-Path -LiteralPath $venvPython -PathType Leaf) -and
            (Test-Path -LiteralPath $statePath -PathType Leaf)
        ) {
            try {
                & $venvPython -m stt_hub.worker.tray $statePath stop | Out-Null
                Start-Sleep -Seconds 2
            }
            catch {
                Write-Note "Agent stop request failed: $($_.Exception.Message)"
            }
        }
        else {
            Write-Note 'Agent state or venv not present; skipping graceful stop'
        }
    }
}

Invoke-RemoveStep 'remove service' {
    Remove-SttHubService -ServiceName $ServiceName -InstallDir $InstallDir
}

Invoke-RemoveStep 'remove wake gate task' {
    Remove-SttHubGateTask -TaskName (Get-SttHubGateTaskName)
}

Invoke-RemoveStep 'stop remaining Desktop processes' {
    Stop-SttHubProcesses -InstallDir $InstallDir
}

Invoke-RemoveStep 'remove shortcuts' {
    Remove-SttHubShortcuts -StartupDir $StartupDir -DesktopDir $DesktopDir
}

if ($installExists) {
    Invoke-RemoveStep 'remove runtime and secrets' {
        foreach ($name in @('worker.env', 'run-worker.cmd', 'venv', 'winsw')) {
            $path = Join-Path $InstallDir $name
            if (Test-Path -LiteralPath $path) {
                Remove-PathSafe $path
                Write-Note "removed $path"
            }
        }
    }
}
else {
    Write-Step 'install directory'
    Write-Note "$InstallDir does not exist; shortcuts, service and state were still cleaned"
}

Invoke-RemoveStep 'remove state' {
    Remove-SttHubState -WorkerId $WorkerId
}

if ($Purge) {
    if ($installExists) {
        Invoke-RemoveStep 'purge install directory' {
            Remove-PathSafe $InstallDir
            Write-Note "removed $InstallDir"
        }
    }
    Write-Note 'Model caches outside the install directory were not removed.'
}
else {
    if ($installExists) {
        Write-Note "kept data and logs under $InstallDir"
        Write-Note 'Run again with -Purge to remove the whole install directory.'
    }
}

Write-Step 'done'
