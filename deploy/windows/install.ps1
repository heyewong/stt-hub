[CmdletBinding(SupportsShouldProcess = $true)]
param(
    [ValidateSet('Desktop', 'Service')]
    [string]$Mode = 'Desktop',

    [string]$InstallDir = (Join-Path $env:LOCALAPPDATA 'stt-hub'),

    [string]$RepoRoot = (Split-Path -Parent (Split-Path -Parent $PSScriptRoot)),

    [string]$WheelPath = '',
    [string]$RequirementsPath = '',
    [string]$LockPath = '',
    [string]$Wheelhouse = '',

    [string]$Python = '',

    [Parameter(Mandatory = $true)]
    [string]$WorkerId,

    [Parameter(Mandatory = $true)]
    [string]$ServerUrl,

    [Parameter(Mandatory = $true)]
    [string]$NatsUrl,

    [string]$Stream = 'STT_TASKS',
    [string]$Consumer = 'stt-worker',
    [string]$Subject = 'stt.tasks.command',
    [ValidateSet('whisperx', 'synthetic')]
    [string]$Backend = 'whisperx',
    [string]$Models = 'whisperx-large-v3',
    [string]$AsrModel = '',
    [string]$AlignmentModels = 'zh=jonatasgrosman/wav2vec2-large-xlsr-53-chinese-zh-cn',
    [string]$DiarizationModel = 'pyannote/speaker-diarization-community-1',
    [string]$Language = 'zh',
    [string]$Device = 'cuda',
    [string]$ComputeType = 'float16',
    [string]$CacheDir = '',
    [string]$FfmpegDir = '',

    [SecureString]$WorkerToken,
    [SecureString]$HfToken,

    [string]$ServiceName = 'stt-hub-worker',
    [string]$WinswPath = '',
    [string]$StartupDir = ([Environment]::GetFolderPath('Startup')),
    [string]$DesktopDir = ([Environment]::GetFolderPath('Desktop')),
    [int]$IdleExitSeconds = 0,
    [int]$GateIntervalSeconds = 5,

    [hashtable]$ExtraEnv = @{},
    [hashtable]$ServiceEnv = @{},

    [switch]$NoTray,
    [switch]$NoDesktopShortcut,
    [switch]$AllowModelDownload,
    [switch]$SkipRuntime,
    [switch]$ReuseRuntime,
    [switch]$AllowUnverifiedPython,
    [switch]$NonInteractive,
    [switch]$DryRun,
    [switch]$Force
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
    throw "stt-hub install: $Message"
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

function ConvertTo-PlainText {
    param([Parameter(Mandatory = $true)][Security.SecureString]$Secure)
    $bstr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($Secure)
    try {
        return [Runtime.InteropServices.Marshal]::PtrToStringBSTR($bstr)
    }
    finally {
        [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
    }
}

function Assert-EnvValue {
    param([string]$Name, [string]$Value)
    if ($Value -match "[`r`n]") {
        Fail "$Name must not contain a newline"
    }
}

function Assert-ServiceEnv {
    param([string]$Name, [string]$Value)
    if ($Name -notmatch '^[A-Za-z_][A-Za-z0-9_]*$') {
        Fail "ServiceEnv name is not a valid environment variable name: $Name"
    }
    if ($Name -match '(?i)(TOKEN|SECRET|PASSWORD|_KEY)$') {
        Fail "ServiceEnv must not carry credentials ($Name); keep secrets in worker.env"
    }
    if ($Value -match '["%]') {
        Fail "ServiceEnv[$Name] must not contain quotes or percent signs"
    }
    Assert-EnvValue "ServiceEnv[$Name]" $Value
}

function Format-EnvXml {
    param([hashtable]$Values)
    $lines = New-Object System.Collections.Generic.List[string]
    foreach ($key in ($Values.Keys | Sort-Object)) {
        $value = [string]$Values[$key]
        if ($key -notmatch '^[A-Za-z_][A-Za-z0-9_]*$') {
            Fail "env name is not a valid environment variable name: $key"
        }
        Assert-EnvValue "env[$key]" $value
        $name = [Security.SecurityElement]::Escape($key)
        $escaped = [Security.SecurityElement]::Escape($value)
        $lines.Add("  <env name=`"$name`" value=`"$escaped`"/>")
    }
    return ($lines -join "`r`n")
}

function Get-PythonVersion {
    param([string]$PythonPath)
    $text = & $PythonPath -c "import sys; print('%d.%d' % sys.version_info[:2])" 2>&1
    if ($LASTEXITCODE -ne 0) {
        Fail "cannot run $PythonPath --version"
    }
    return ($text | Out-String).Trim()
}

function Get-FreeSpaceGb {
    param([string]$Path)
    $qualifier = Split-Path -Qualifier $Path
    if (-not $qualifier) {
        $qualifier = Split-Path -Qualifier (Resolve-Path $Path).Path
    }
    $disk = Get-CimInstance Win32_LogicalDisk -Filter "DeviceID='$qualifier'"
    if (-not $disk) {
        return $null
    }
    return [math]::Round($disk.FreeSpace / 1GB, 1)
}

function Set-PrivateFileAcl {
    param([string]$Path, [switch]$AllowSystem)
    $sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
    & icacls.exe $Path /inheritance:r /grant:r "*${sid}:(M)" | Out-Null
    if ($LASTEXITCODE -ne 0) {
        Fail "icacls failed for $Path"
    }
    if ($AllowSystem) {
        & icacls.exe $Path /grant:r "*S-1-5-18:(R)" | Out-Null
        if ($LASTEXITCODE -ne 0) {
            Fail "icacls failed to grant SYSTEM read on $Path"
        }
    }
}

function New-Shortcut {
    param(
        [string]$Path,
        [string]$Target,
        [string]$Arguments,
        [string]$WorkingDirectory,
        [int]$WindowStyle = 7
    )
    $shell = New-Object -ComObject WScript.Shell
    $shortcut = $shell.CreateShortcut($Path)
    $shortcut.TargetPath = $Target
    $shortcut.Arguments = $Arguments
    $shortcut.WorkingDirectory = $WorkingDirectory
    $shortcut.WindowStyle = $WindowStyle
    $shortcut.Save()
}

function Invoke-InstallStep {
    param([string]$Name, [scriptblock]$Action)
    Write-Step $Name
    if ($DryRun) {
        Write-Note '(dry-run: not executed)'
        return
    }
    & $Action
}

if ([Environment]::OSVersion.Platform -ne [PlatformID]::Win32NT) {
    Fail 'this installer only supports Windows'
}
if (-not [Environment]::Is64BitOperatingSystem) {
    Fail 'a 64-bit Windows installation is required'
}
if ($IdleExitSeconds -lt 0) {
    Fail 'IdleExitSeconds must be zero or positive'
}
if ($GateIntervalSeconds -lt 1) {
    Fail 'GateIntervalSeconds must be at least 1'
}

if (-not $Python) {
    $command = Get-Command python.exe -ErrorAction SilentlyContinue
    if (-not $command) {
        $command = Get-Command python -ErrorAction SilentlyContinue
    }
    if (-not $command) {
        Fail 'Python 3.11 x64 was not found on PATH; pass -Python <path-to-python.exe>'
    }
    $Python = $command.Source
}
if (-not (Test-Path -LiteralPath $Python -PathType Leaf)) {
    Fail "Python executable not found: $Python"
}

$pythonVersion = Get-PythonVersion $Python
if ($pythonVersion -ne '3.11' -and -not $AllowUnverifiedPython) {
    Fail "Python $pythonVersion is not the measured Worker runtime (3.11). Pass -AllowUnverifiedPython to override."
}

$bundlePayload = Join-Path $PSScriptRoot 'payload'
$bundleRequirements = Join-Path $bundlePayload 'requirements-whisperx.txt'
$bundleLock = Join-Path $bundlePayload 'requirements-whisperx-win311-lock.txt'
$repoRequirements = ''
$repoLock = ''
if ($RepoRoot -and [IO.Directory]::Exists($RepoRoot)) {
    $repoRequirements = Join-Path $RepoRoot 'deploy\worker\requirements-whisperx.txt'
    $repoLock = Join-Path $RepoRoot 'deploy\worker\requirements-whisperx-win311-lock.txt'
}

if (-not $RequirementsPath) {
    if (Test-Path -LiteralPath $bundleRequirements -PathType Leaf) {
        $RequirementsPath = $bundleRequirements
    }
    elseif ($repoRequirements -and (Test-Path -LiteralPath $repoRequirements -PathType Leaf)) {
        $RequirementsPath = $repoRequirements
    }
}
if ($RequirementsPath -and -not (Test-Path -LiteralPath $RequirementsPath -PathType Leaf)) {
    Fail "requirements file not found: $RequirementsPath"
}

if (-not $LockPath) {
    if (Test-Path -LiteralPath $bundleLock -PathType Leaf) {
        $LockPath = $bundleLock
    }
    elseif ($repoLock -and (Test-Path -LiteralPath $repoLock -PathType Leaf)) {
        $LockPath = $repoLock
    }
}
if ($LockPath -and -not (Test-Path -LiteralPath $LockPath -PathType Leaf)) {
    Fail "lock file not found: $LockPath"
}
if (-not $LockPath -and -not $RequirementsPath) {
    Fail 'neither the Python 3.11 lock nor requirements-whisperx.txt was found'
}

if (-not $WheelPath -and (Test-Path -LiteralPath $bundlePayload -PathType Container)) {
    $wheels = @(Get-ChildItem -LiteralPath $bundlePayload -Filter '*.whl' -File)
    if ($wheels.Count -eq 1) {
        $WheelPath = $wheels[0].FullName
    }
    elseif ($wheels.Count -gt 1) {
        Fail "multiple wheels found in $bundlePayload; pass -WheelPath explicitly"
    }
}
if ($WheelPath -and -not (Test-Path -LiteralPath $WheelPath -PathType Leaf)) {
    Fail "wheel not found: $WheelPath"
}
if (-not $WheelPath -and -not ($RepoRoot -and [IO.Directory]::Exists($RepoRoot))) {
    Fail 'no wheel in payload\ and the source checkout was not found; pass -WheelPath'
}

Write-Step 'preflight'
if ($Backend -eq 'whisperx') {
    $nvidiaSmi = Get-Command nvidia-smi.exe -ErrorAction SilentlyContinue
    if (-not $nvidiaSmi) {
        Fail 'nvidia-smi was not found; install the NVIDIA driver before the Worker runtime'
    }
    Write-Note "GPU: $((& $nvidiaSmi.Source --query-gpu=name --format=csv,noheader | Select-Object -First 1))"
}

$freeGb = Get-FreeSpaceGb $InstallDir
if ($null -ne $freeGb -and $freeGb -lt 20) {
    Fail "at least 20 GB free is required under $InstallDir; found $freeGb GB"
}

$envPath = Join-Path $InstallDir 'worker.env'
if ((Test-Path -LiteralPath $envPath) -and -not $Force) {
    Fail "$envPath already exists; pass -Force to replace the configuration"
}

if ($Mode -eq 'Service') {
    if ($IdleExitSeconds -gt 0) {
        Fail 'IdleExitSeconds is currently supported only in Desktop mode; Service mode needs a separate gate service'
    }
    $existing = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
    if ($existing -and -not $Force) {
        Fail "service $ServiceName already exists; pass -Force to replace it"
    }
    if (-not (Test-Path -LiteralPath $WinswPath -PathType Leaf)) {
        Fail 'Service mode needs -WinswPath pointing at a pinned WinSW.exe'
    }
}

$existingService = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
if ($Mode -eq 'Desktop') {
    if ($existingService -and -not $Force) {
        Fail "service $ServiceName already exists; pass -Force to replace it with a Desktop install"
    }
}
else {
    $desktopShortcuts = @(
        Get-SttHubShortcutPaths -StartupDir $StartupDir -DesktopDir $DesktopDir |
            Where-Object { Test-Path -LiteralPath $_ }
    )
    if ($desktopShortcuts.Count -gt 0 -and -not $Force) {
        Fail 'Desktop shortcuts exist; pass -Force to switch this install to Service mode'
    }
}

$venvDir = Join-Path $InstallDir 'venv'
$venvPython = Join-Path $venvDir 'Scripts\python.exe'
$venvPythonw = Join-Path $venvDir 'Scripts\pythonw.exe'
$launcher = Join-Path $InstallDir 'run-worker.cmd'
$logDir = Join-Path $InstallDir 'logs'
$dataDir = Join-Path $InstallDir 'data'
# WorkerAgent derives its state directory from LOCALAPPDATA, not from the
# install directory. Keep the Tray shortcut aligned with that path.
$statePath = Join-Path (Join-Path $env:LOCALAPPDATA 'stt-hub') "$WorkerId.json"

if (-not $DryRun) {
    New-Item -ItemType Directory -Force -Path $InstallDir, $logDir, $dataDir | Out-Null
}

if ($Mode -eq 'Desktop') {
    if ($existingService) {
        Invoke-InstallStep 'remove existing service' {
            Remove-SttHubService -ServiceName $ServiceName -InstallDir $InstallDir
        }
    }
}
else {
    Invoke-InstallStep 'remove desktop shortcuts' {
        Remove-SttHubShortcuts -StartupDir $StartupDir -DesktopDir $DesktopDir
    }
}

$existingDesktopPids = @(Get-SttHubProcessIds -InstallDir $InstallDir)
if ($existingDesktopPids.Count -gt 0) {
    if (-not $Force) {
        Fail 'stt-hub Desktop processes are running; stop them or pass -Force to replace the install'
    }
    Invoke-InstallStep 'stop existing desktop processes' {
        Stop-SttHubProcesses -InstallDir $InstallDir
    }
}

Invoke-InstallStep 'runtime' {
    if ($SkipRuntime) {
        if (-not (Test-Path -LiteralPath $venvPython -PathType Leaf)) {
            Fail "-SkipRuntime was requested but $venvPython does not exist"
        }
        Write-Note 'runtime install skipped'
        return
    }

    if (Test-Path -LiteralPath $venvPython -PathType Leaf) {
        if ($ReuseRuntime) {
            Write-Note "reusing existing venv $venvDir"
            if ($WheelPath) {
                Write-Note 'upgrading the stt-hub wheel in the reused venv'
                & $venvPython -m pip install --force-reinstall --no-deps $WheelPath
                if ($LASTEXITCODE -ne 0) { Fail 'stt-hub wheel upgrade failed' }
            }
            return
        }
        if (-not $Force) {
            Fail "$venvDir already exists; pass -ReuseRuntime to reuse it or -Force to replace it"
        }
        Write-Note "removing existing venv $venvDir"
        Remove-PathSafe $venvDir
    }

    if (-not (Test-Path -LiteralPath $venvPython -PathType Leaf)) {
        Write-Note "creating venv at $venvDir"
        & $Python -m venv $venvDir
        if ($LASTEXITCODE -ne 0) {
            Fail 'python -m venv failed'
        }
    }

    & $venvPython -m pip install --upgrade pip
    if ($LASTEXITCODE -ne 0) { Fail 'pip upgrade failed' }

    if ($LockPath) {
        if ($Wheelhouse) {
            if (-not (Test-Path -LiteralPath $Wheelhouse -PathType Container)) {
                Fail "wheelhouse directory not found: $Wheelhouse"
            }
            $localWheels = @(Get-ChildItem -LiteralPath $Wheelhouse -Filter '*.whl' -File)
            foreach ($localWheel in $localWheels) {
                Write-Note "preinstalling local wheel $($localWheel.Name)"
                & $venvPython -m pip install $localWheel.FullName --no-deps
                if ($LASTEXITCODE -ne 0) {
                    Fail "local wheel installation failed: $($localWheel.Name)"
                }
            }
            if ($localWheels.Count -eq 0) {
                Write-Note "wheelhouse contains no wheels: $Wheelhouse"
            }
        }

        & $venvPython -m pip install -r $LockPath --no-deps
        if ($LASTEXITCODE -ne 0) { Fail 'locked Worker dependency installation failed' }

        if ($WheelPath) {
            & $venvPython -m pip install $WheelPath --no-deps
            if ($LASTEXITCODE -ne 0) { Fail 'stt-hub wheel installation failed' }
        }
        else {
            & $venvPython -m pip install $RepoRoot --no-deps
            if ($LASTEXITCODE -ne 0) { Fail 'stt-hub package installation failed' }
        }

        & $venvPython -m pip install 'pystray==0.19.5' 'six==1.17.0' --no-deps
        if ($LASTEXITCODE -ne 0) { Fail 'Tray dependency installation failed' }
    }
    else {
        & $venvPython -m pip install -r $RequirementsPath
        if ($LASTEXITCODE -ne 0) { Fail 'Worker dependency installation failed' }

        if ($WheelPath) {
            & $venvPython -m pip install $WheelPath
            if ($LASTEXITCODE -ne 0) { Fail 'stt-hub wheel installation failed' }
        }
        else {
            & $venvPython -m pip install $RepoRoot
            if ($LASTEXITCODE -ne 0) { Fail 'stt-hub package installation failed' }
        }

        & $venvPython -m pip install 'pystray>=0.19,<1' 'Pillow>=10,<13'
        if ($LASTEXITCODE -ne 0) { Fail 'Tray dependency installation failed' }
    }
}

if (-not $WorkerToken) {
    if ($NonInteractive -or $DryRun) {
        Fail '-WorkerToken is required in non-interactive or dry-run mode'
    }
    $WorkerToken = Read-Host 'Worker token (input hidden)' -AsSecureString
}
$workerTokenText = ConvertTo-PlainText $WorkerToken
if (-not $workerTokenText) {
    Fail 'Worker token must not be empty'
}

$hfTokenText = ''
if ($HfToken) {
    $hfTokenText = ConvertTo-PlainText $HfToken
}

if (-not $CacheDir) {
    $CacheDir = Join-Path $env:LOCALAPPDATA 'stt-hub\models'
}
$hfOffline = if ($AllowModelDownload) { '0' } else { '1' }

$runtimeOnlyEnvKeys = @('HF_HOME', 'HF_HUB_OFFLINE', 'TRANSFORMERS_OFFLINE', 'PATH')
$envValues = [ordered]@{}
$envValues['STT_HUB_WORKER_ID'] = $WorkerId
$envValues['STT_HUB_WORKER_TOKEN'] = $workerTokenText
$envValues['STT_HUB_SERVER_URL'] = $ServerUrl
$envValues['STT_HUB_NATS_URL'] = $NatsUrl
$envValues['STT_HUB_NATS_STREAM'] = $Stream
$envValues['STT_HUB_NATS_CONSUMER'] = $Consumer
$envValues['STT_HUB_NATS_SUBJECT'] = $Subject
$envValues['STT_HUB_WORKER_BACKEND'] = $Backend
$envValues['STT_HUB_WORKER_MODELS'] = $Models
if ($AsrModel) {
    $envValues['STT_HUB_WHISPERX_ASR_MODEL'] = $AsrModel
}
$envValues['STT_HUB_WHISPERX_ALIGNMENT_MODELS'] = $AlignmentModels
$envValues['STT_HUB_WHISPERX_DIARIZATION_MODEL'] = $DiarizationModel
$envValues['STT_HUB_WHISPERX_DIARIZATION_ENABLED'] = 'true'
$envValues['STT_HUB_WHISPERX_LANGUAGE'] = $Language
$envValues['STT_HUB_WHISPERX_DEVICE'] = $Device
$envValues['STT_HUB_WHISPERX_COMPUTE_TYPE'] = $ComputeType
$envValues['STT_HUB_WHISPERX_CACHE_DIR'] = $CacheDir
$envValues['STT_HUB_WHISPERX_LOCAL_FILES_ONLY'] = if ($AllowModelDownload) { 'false' } else { 'true' }
$envValues['STT_HUB_WORKER_IDLE_EXIT_SECONDS'] = [string]$IdleExitSeconds
$envValues['STT_HUB_WORKER_GATE_INTERVAL_SECONDS'] = [string]$GateIntervalSeconds
$envValues['STT_HUB_WORKER_LAUNCHER'] = $launcher
$envValues['STT_HUB_WORKER_HEARTBEAT'] = Join-Path (Join-Path $env:LOCALAPPDATA 'stt-hub') 'worker-heartbeat.json'
$envValues['STT_HUB_WORKER_HEARTBEAT_INTERVAL_SECONDS'] = '10'
$envValues['STT_HUB_WORKER_LOG'] = Join-Path $logDir 'worker.log'
$envValues['STT_HUB_WORKER_STARTUP_TIMEOUT_SECONDS'] = '180'
if ($hfTokenText) {
    $envValues['STT_HUB_WHISPERX_HF_TOKEN'] = $hfTokenText
}
foreach ($key in ($ExtraEnv.Keys | Sort-Object)) {
    if ($key -notmatch '^[A-Za-z_][A-Za-z0-9_]*$') {
        Fail "ExtraEnv name is not a valid environment variable name: $key"
    }
    if ($runtimeOnlyEnvKeys -contains $key) {
        Fail "ExtraEnv[$key] is a process-level variable; use -CacheDir, -AllowModelDownload or -ServiceEnv"
    }
    Assert-EnvValue $key ([string]$ExtraEnv[$key])
    $envValues[$key] = [string]$ExtraEnv[$key]
}

$envLines = New-Object System.Collections.Generic.List[string]
$envLines.Add('# Generated by deploy/windows/install.ps1. Do not commit this file.')
foreach ($key in $envValues.Keys) {
    $envLines.Add("$key=$($envValues[$key])")
}

$resolvedFfmpegDir = $FfmpegDir
if (-not $resolvedFfmpegDir) {
    $ffmpeg = Get-Command ffmpeg.exe -ErrorAction SilentlyContinue
    if ($ffmpeg) {
        $resolvedFfmpegDir = Split-Path -Parent $ffmpeg.Source
    }
}
if (-not $resolvedFfmpegDir) {
    Fail 'ffmpeg.exe was not found on PATH; pass -FfmpegDir <directory>'
}

Invoke-InstallStep 'configuration' {
    $envPath = Join-Path $InstallDir 'worker.env'
    foreach ($line in $envLines) {
        if ($line.StartsWith('#')) {
            continue
        }
        $name, $value = $line.Split('=', 2)
        Assert-EnvValue $name $value
    }
    [IO.File]::WriteAllLines(
        $envPath,
        $envLines.ToArray(),
        ([Text.UTF8Encoding]::new($false))
    )
    Set-PrivateFileAcl $envPath -AllowSystem:($Mode -eq 'Service')
    Write-Note "wrote $envPath (ACL: current user + SYSTEM read)"
}

Invoke-InstallStep 'launcher' {
    $runLine = "`"$venvPython`" -m stt_hub.worker.boot"
    $rotationLine = ''
    if ($Mode -eq 'Desktop') {
        $runLine = "$runLine >> `"%~dp0logs\worker-launcher.log`" 2>&1"
        $rotationLine = 'if exist "%~dp0logs\worker-launcher.log" for %%I in ("%~dp0logs\worker-launcher.log") do if %%~zI GTR 10485760 move /y "%%~fI" "%~dp0logs\worker-launcher.1.log" >nul'
    }
    $serviceEnvLines = New-Object System.Collections.Generic.List[string]
    foreach ($key in ($ServiceEnv.Keys | Sort-Object)) {
        Assert-ServiceEnv $key ([string]$ServiceEnv[$key])
        $serviceEnvLines.Add("set `"$key=$($ServiceEnv[$key])`"")
    }
    $launcherText = @"
@echo off
setlocal EnableExtensions DisableDelayedExpansion
set "STT_HUB_ENV_FILE=%~dp0worker.env"
if not exist "%STT_HUB_ENV_FILE%" exit /b 78
for /f "usebackq eol=# tokens=1,* delims==" %%A in ("%STT_HUB_ENV_FILE%") do (
  if not "%%~A"=="" set "%%~A=%%~B"
)
set "PATH=$resolvedFfmpegDir;%PATH%"
set "HF_HOME=$CacheDir"
set "HF_HUB_OFFLINE=$hfOffline"
set "TRANSFORMERS_OFFLINE=$hfOffline"
$($serviceEnvLines -join "`r`n")
cd /d "%~dp0"
$rotationLine
$runLine
exit /b %ERRORLEVEL%
"@
    [IO.File]::WriteAllText($launcher, $launcherText, ([Text.UTF8Encoding]::new($false)))
    Write-Note "wrote $launcher"
}

if ($Mode -eq 'Desktop') {
    Invoke-InstallStep 'desktop autostart' {
        $startup = $StartupDir
        New-Item -ItemType Directory -Force -Path $startup | Out-Null
        Remove-SttHubShortcuts -StartupDir $StartupDir -DesktopDir $DesktopDir

        if (-not $NoTray) {
            $trayShortcut = Join-Path $startup 'stt-hub Tray.lnk'
            New-Shortcut -Path $trayShortcut -Target $venvPythonw `
                -Arguments "-m stt_hub.worker.tray `"$statePath`" --gui" `
                -WorkingDirectory $InstallDir
            Write-Note "Tray shortcut: $trayShortcut"

            if (-not $NoDesktopShortcut) {
                $desktop = $DesktopDir
                if ($desktop) {
                    $desktopTray = Join-Path $desktop 'stt-hub Tray.lnk'
                    New-Shortcut -Path $desktopTray -Target $venvPythonw `
                        -Arguments "-m stt_hub.worker.tray `"$statePath`" --gui" `
                        -WorkingDirectory $InstallDir
                    Write-Note "Desktop Tray shortcut: $desktopTray"
                }
            }
        }

        if ($IdleExitSeconds -gt 0) {
            $gateLog = Join-Path $logDir 'gate.log'
            Register-SttHubGateTask -TaskName (Get-SttHubGateTaskName) -Pythonw $venvPythonw `
                -StatePath $statePath -EnvFile (Join-Path $InstallDir 'worker.env') `
                -Launcher $launcher -LogFile $gateLog -WorkingDirectory $InstallDir `
                -IntervalSeconds $GateIntervalSeconds
            Write-Note "Wake gate scheduled task: $(Get-SttHubGateTaskName)"
            Write-Note 'The task re-runs every 5 minutes; a dead gate is back within 5 minutes.'
            Write-Note "Idle exit: ${IdleExitSeconds}s (the gate starts the Worker on demand)."
        }
        else {
            Remove-SttHubGateTask -TaskName (Get-SttHubGateTaskName)
            $workerShortcut = Join-Path $startup 'stt-hub Worker.lnk'
            New-Shortcut -Path $workerShortcut -Target $env:ComSpec `
                -Arguments "/c `"`"$launcher`"`"" -WorkingDirectory $InstallDir
            Write-Note "Worker shortcut: $workerShortcut"
        }

        Write-Note 'Desktop mode starts at user logon; it does not run before login.'
    }
}
else {
    Invoke-InstallStep 'service' {
        # Desktop->Service switches must not leave a user-session gate behind.
        Remove-SttHubGateTask -TaskName (Get-SttHubGateTaskName)
        if ($NoTray) {
            Write-Note 'service mode is headless by design'
        }
        else {
            Write-Note 'service mode does not create a Tray shortcut: a LocalSystem service and the interactive user do not share the Agent named pipe.'
        }

        $winswDir = Join-Path $InstallDir 'winsw'
        New-Item -ItemType Directory -Force -Path $winswDir | Out-Null
        $serviceExe = Join-Path $winswDir "$ServiceName.exe"
        $serviceXml = Join-Path $winswDir "$ServiceName.xml"

        $existing = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
        if ($existing) {
            if (-not $Force) {
                Fail "service $ServiceName already exists; pass -Force to replace it"
            }
            Write-Note "stopping existing service $ServiceName"
            $previous = $ErrorActionPreference
            $ErrorActionPreference = 'Continue'
            try {
                & sc.exe stop $ServiceName | Out-Null
                $deadline = (Get-Date).AddSeconds(45)
                while ((Get-Date) -lt $deadline) {
                    $current = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
                    if (-not $current -or $current.Status -eq 'Stopped') { break }
                    Start-Sleep -Seconds 1
                }
                $current = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
                if ($current -and $current.Status -ne 'Stopped') {
                    Write-Note "service did not stop within 45s; terminating its process tree"
                    $servicePid = (Get-CimInstance Win32_Service -Filter "Name='$ServiceName'" -ErrorAction SilentlyContinue).ProcessId
                    if ($servicePid) {
                        & taskkill.exe /PID $servicePid /T /F 2>&1 | Out-Null
                    }
                    & sc.exe delete $ServiceName | Out-Null
                }
                elseif (Test-Path -LiteralPath $serviceExe -PathType Leaf) {
                    & $serviceExe uninstall 2>&1 | Out-Null
                }
                else {
                    & sc.exe delete $ServiceName | Out-Null
                }
                $deleteDeadline = (Get-Date).AddSeconds(15)
                while ((Get-Date) -lt $deleteDeadline) {
                    if (-not (Get-Service -Name $ServiceName -ErrorAction SilentlyContinue)) { break }
                    Start-Sleep -Seconds 1
                }
            }
            finally {
                $ErrorActionPreference = $previous
            }
        }

        Copy-Item -LiteralPath $WinswPath -Destination $serviceExe -Force
        $xmlTemplate = Join-Path $PSScriptRoot 'stt-hub-worker.xml.template'
        foreach ($key in $ServiceEnv.Keys) {
            Assert-ServiceEnv $key ([string]$ServiceEnv[$key])
        }
        $serviceVars = @{}
        foreach ($key in $envValues.Keys) {
            $serviceVars[$key] = [string]$envValues[$key]
        }
        $serviceVars['HF_HOME'] = $CacheDir
        $serviceVars['HF_HUB_OFFLINE'] = $hfOffline
        $serviceVars['TRANSFORMERS_OFFLINE'] = $hfOffline
        foreach ($key in $ServiceEnv.Keys) {
            $serviceVars[$key] = [string]$ServiceEnv[$key]
        }
        $machinePath = [Environment]::GetEnvironmentVariable('Path', 'Machine')
        if ($machinePath) {
            $serviceVars['PATH'] = "$resolvedFfmpegDir;$machinePath"
        }
        else {
            $serviceVars['PATH'] = $resolvedFfmpegDir
        }
        $xml = [IO.File]::ReadAllText($xmlTemplate)
        $xml = $xml.Replace('@@SERVICE_ID@@', [Security.SecurityElement]::Escape($ServiceName))
        $xml = $xml.Replace('@@INSTALL_DIR@@', [Security.SecurityElement]::Escape($InstallDir))
        $xml = $xml.Replace('@@LOG_DIR@@', [Security.SecurityElement]::Escape($logDir))
        $xml = $xml.Replace('@@EXECUTABLE@@', [Security.SecurityElement]::Escape($venvPython))
        $xml = $xml.Replace('@@ARGUMENTS@@', '-m stt_hub.worker.boot')
        $xml = $xml.Replace('@@SERVICE_ENV@@', (Format-EnvXml $serviceVars))
        [IO.File]::WriteAllText($serviceXml, $xml, ([Text.UTF8Encoding]::new($false)))
        Set-PrivateFileAcl $serviceXml -AllowSystem

        & $serviceExe install
        if ($LASTEXITCODE -ne 0) { Fail 'WinSW service install failed' }
        & sc.exe config $ServiceName start= auto | Out-Null
        if ($LASTEXITCODE -ne 0) { Fail 'failed to set the service to automatic start' }
        try {
            Start-Service -Name $ServiceName
        }
        catch {
            Write-Note "service failed to start; removing the registration"
            & $serviceExe uninstall | Out-Null
            throw
        }
        Write-Note "service: $ServiceName"
    }
}

Write-Step 'done'
Write-Note "install dir: $InstallDir"
Write-Note "env file:   $(Join-Path $InstallDir 'worker.env')"
Write-Note "logs:       $logDir"
if ($Mode -eq 'Desktop') {
    Write-Note 'Sign out and back in, or start the generated Startup shortcut(s) manually.'
}
else {
    Write-Note "Inspect with: sc.exe query $ServiceName"
}
Write-Note 'The Worker token and HF token are stored only in worker.env; never commit that file.'
