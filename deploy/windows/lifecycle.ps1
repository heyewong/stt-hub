# Shared lifecycle helpers for the Windows installer and uninstaller.
#
# Both scripts dot-source this file from their own directory. Keep the helpers
# scoped to the stt-hub install directory and the exact shortcut names so a
# cleanup never touches unrelated user files.

function Write-LifecycleNote {
    param([string]$Message)
    Write-Host "    $Message" -ForegroundColor DarkGray
}

function Get-SttHubGateTaskName {
    # Task Scheduler, not a Startup shortcut: a shortcut cannot bring the gate
    # back after it dies mid-session (the 10h soak lost 17/30 cycles that way).
    return 'stt-hub Gate'
}

function Remove-SttHubGateTask {
    param([string]$TaskName = 'stt-hub Gate')
    if (-not (Get-Command Get-ScheduledTask -ErrorAction SilentlyContinue)) {
        return
    }
    $task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if (-not $task) {
        return
    }
    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
    Write-LifecycleNote "removed scheduled task $TaskName"
}

function Register-SttHubGateTask {
    param(
        [string]$TaskName,
        [string]$Pythonw,
        [string]$StatePath,
        [string]$EnvFile,
        [string]$Launcher,
        [string]$LogFile,
        [string]$WorkingDirectory,
        [int]$IntervalSeconds,
        [int]$RestartMinutes = 5
    )
    if (-not (Get-Command Register-ScheduledTask -ErrorAction SilentlyContinue)) {
        throw 'stt-hub lifecycle: the ScheduledTasks module is required for the desktop wake gate'
    }
    $arguments = "-m stt_hub.worker.gate `"$StatePath`" --env-file `"$EnvFile`" --launcher `"$Launcher`" --interval $IntervalSeconds --log-file `"$LogFile`""
    $action = New-ScheduledTaskAction -Execute $Pythonw -Argument $arguments -WorkingDirectory $WorkingDirectory
    # whoami-shaped identity ("MACHINE\user" or "DOMAIN\user"); USERDOMAIN is
    # the unqualified "WORKGROUP" on workgroup machines and Task Scheduler
    # rejects it.
    $userId = [Security.Principal.WindowsIdentity]::GetCurrent().Name
    # At logon for the normal case, plus a repeating trigger so Task Scheduler
    # restarts the gate after a crash or an AV kill. MultipleInstances=IgnoreNew
    # makes the repetition a no-op while the gate is alive.
    $logon = New-ScheduledTaskTrigger -AtLogOn -User $userId
    $periodic = New-ScheduledTaskTrigger -Once -At ((Get-Date).AddMinutes(1)) `
        -RepetitionInterval (New-TimeSpan -Minutes $RestartMinutes) `
        -RepetitionDuration (New-TimeSpan -Days 3650)
    $principal = New-ScheduledTaskPrincipal -UserId $userId `
        -LogonType Interactive -RunLevel Limited
    $settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew `
        -ExecutionTimeLimit ([TimeSpan]::Zero) `
        -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) `
        -StartWhenAvailable -DontStopIfGoingOnBatteries -AllowStartIfOnBatteries
    Remove-SttHubGateTask -TaskName $TaskName
    Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger @($logon, $periodic) `
        -Principal $principal -Settings $settings `
        -Description 'stt-hub Worker wake gate (idle-exit, on-demand Worker start)' | Out-Null
    Write-LifecycleNote "registered scheduled task $TaskName"
}

function Get-SttHubShortcutPaths {
    param(
        [string]$StartupDir,
        [string]$DesktopDir
    )
    $paths = New-Object System.Collections.Generic.List[string]
    if ($StartupDir) {
        $paths.Add((Join-Path $StartupDir 'stt-hub Worker.lnk'))
        $paths.Add((Join-Path $StartupDir 'stt-hub Tray.lnk'))
        $paths.Add((Join-Path $StartupDir 'stt-hub Gate.lnk'))
    }
    if ($DesktopDir) {
        $paths.Add((Join-Path $DesktopDir 'stt-hub Tray.lnk'))
    }
    return $paths.ToArray()
}

function Remove-SttHubShortcuts {
    param(
        [string]$StartupDir,
        [string]$DesktopDir
    )
    foreach ($path in (Get-SttHubShortcutPaths -StartupDir $StartupDir -DesktopDir $DesktopDir)) {
        if (Test-Path -LiteralPath $path) {
            Remove-Item -LiteralPath $path -Force
            Write-LifecycleNote "removed $path"
        }
    }
}

function Get-SttHubProcessIds {
    param([string]$InstallDir)
    if (-not $InstallDir) {
        return @()
    }
    $modules = @('stt_hub.worker.boot', 'stt_hub.worker.gate', 'stt_hub.worker.tray', 'stt_hub.worker.run')
    $all = @(Get-CimInstance Win32_Process -ErrorAction SilentlyContinue)
    $ids = New-Object 'System.Collections.Generic.HashSet[int]'

    foreach ($process in $all) {
        $commandLine = [string]$process.CommandLine
        if (-not $commandLine) {
            continue
        }
        if ($commandLine.IndexOf($InstallDir, [StringComparison]::OrdinalIgnoreCase) -lt 0) {
            continue
        }
        foreach ($module in $modules) {
            if ($commandLine.IndexOf($module, [StringComparison]::OrdinalIgnoreCase) -ge 0) {
                [void]$ids.Add([int]$process.ProcessId)
                break
            }
        }
    }

    # The venv python launcher starts a base-interpreter child whose command
    # line contains the module but no longer contains the install directory.
    # Include those children through the parent chain.
    $changed = $true
    while ($changed) {
        $changed = $false
        foreach ($process in $all) {
            $processId = [int]$process.ProcessId
            if ($ids.Contains($processId)) {
                continue
            }
            if (-not $ids.Contains([int]$process.ParentProcessId)) {
                continue
            }
            $commandLine = [string]$process.CommandLine
            if (-not $commandLine) {
                continue
            }
            foreach ($module in $modules) {
                if ($commandLine.IndexOf($module, [StringComparison]::OrdinalIgnoreCase) -ge 0) {
                    [void]$ids.Add($processId)
                    $changed = $true
                    break
                }
            }
        }
    }

    $result = New-Object System.Collections.Generic.List[int]
    foreach ($processId in $ids) {
        $result.Add($processId)
    }
    return $result.ToArray()
}

function Stop-SttHubProcesses {
    param([string]$InstallDir)
    $ids = @(Get-SttHubProcessIds -InstallDir $InstallDir)
    if ($ids.Count -eq 0) {
        return
    }
    $processes = @(
        Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
            Where-Object { $ids -contains [int]$_.ProcessId }
    )
    $ordered = $processes | Sort-Object @{ Expression = {
        $commandLine = [string]$_.CommandLine
        if ($commandLine.IndexOf('stt_hub.worker.gate', [StringComparison]::OrdinalIgnoreCase) -ge 0) {
            0
        }
        elseif ($commandLine.IndexOf('stt_hub.worker.tray', [StringComparison]::OrdinalIgnoreCase) -ge 0) {
            1
        }
        else {
            2
        }
    } }
    foreach ($process in $ordered) {
        try {
            Stop-Process -Id $process.ProcessId -Force -ErrorAction Stop
            Write-LifecycleNote "stopped PID $($process.ProcessId) $($process.Name)"
        }
        catch {
            Write-LifecycleNote "could not stop PID $($process.ProcessId): $($_.Exception.Message)"
        }
    }
}

function Remove-SttHubState {
    param(
        [string]$WorkerId,
        [string]$StateDir = (Join-Path $env:LOCALAPPDATA 'stt-hub')
    )
    if (-not (Test-Path -LiteralPath $StateDir -PathType Container)) {
        return
    }
    $fixed = @(
        "$WorkerId.json",
        "$WorkerId.asleep",
        "$WorkerId.gate.json",
        "$WorkerId.gate.lock",
        "$WorkerId.lock",
        "$WorkerId.paused",
        "$WorkerId.tray.lock",
        'worker-heartbeat.json'
    )
    foreach ($name in $fixed) {
        $path = Join-Path $StateDir $name
        if (Test-Path -LiteralPath $path) {
            Remove-Item -LiteralPath $path -Force
            Write-LifecycleNote "removed $path"
        }
    }
    foreach ($item in @(Get-ChildItem -LiteralPath $StateDir -Filter "$WorkerId.*" -File -ErrorAction SilentlyContinue)) {
        if ($fixed -notcontains $item.Name) {
            Remove-Item -LiteralPath $item.FullName -Force
            Write-LifecycleNote "removed $($item.FullName)"
        }
    }
    $remaining = @(Get-ChildItem -LiteralPath $StateDir -Force -ErrorAction SilentlyContinue)
    if ($remaining.Count -eq 0) {
        Remove-Item -LiteralPath $StateDir -Force
        Write-LifecycleNote "removed empty $StateDir"
    }
}

function Remove-SttHubService {
    param(
        [string]$ServiceName,
        [string]$InstallDir
    )
    $service = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
    if (-not $service) {
        return
    }
    $serviceExe = Join-Path $InstallDir "winsw\$ServiceName.exe"
    if (Test-Path -LiteralPath $serviceExe -PathType Leaf) {
        & $serviceExe stop 2>&1 | Out-Null
        & $serviceExe uninstall 2>&1 | Out-Null
    }
    else {
        & sc.exe stop $ServiceName 2>&1 | Out-Null
        & sc.exe delete $ServiceName 2>&1 | Out-Null
    }
    $deadline = (Get-Date).AddSeconds(20)
    while ((Get-Date) -lt $deadline) {
        if (-not (Get-Service -Name $ServiceName -ErrorAction SilentlyContinue)) {
            break
        }
        Start-Sleep -Seconds 1
    }
    $remaining = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
    if ($remaining) {
        $servicePid = (Get-CimInstance Win32_Service -Filter "Name='$ServiceName'" -ErrorAction SilentlyContinue).ProcessId
        if ($servicePid) {
            & taskkill.exe /PID $servicePid /T /F 2>&1 | Out-Null
        }
        & sc.exe delete $ServiceName 2>&1 | Out-Null
    }
    Write-LifecycleNote "removed service $ServiceName"
}
