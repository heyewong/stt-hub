# STT-Hub 4070 worker 启动/自愈脚本（Windows 侧）。
#
# 分层职责（这次加固的核心）：
#   systemd  = 管进程（Restart=always，干净退出也会拉起）
#   本脚本    = 管「WSL 发行版 + 单元」这一层：发行版被关掉时把它拉起来，单元没跑就 start，
#              心跳停了就 restart。
# 以前这两层混在一起（计划任务只在登录时跑一次），于是进程被 SIGTERM 干净退出后，
# 要等到下次登录才有人管——实测停了 17 分钟没人发现。
$ErrorActionPreference = 'Continue'
$log = Join-Path $PSScriptRoot 'launcher.log'
function Log($msg) {
    $line = "{0} {1}" -f (Get-Date -Format 'yyyy-MM-dd HH:mm:ss'), $msg
    Add-Content -Path $log -Value $line -Encoding UTF8
}

function Wsl([string[]]$argv) {
    & wsl.exe @argv 2>&1 | Out-String
}

Log 'tick start'

try {
    # 1) 发行版活着吗？起不来的话后面都白搭。
    $probe = (Wsl @('-d', 'Ubuntu', '-u', 'root', '-e', 'true')).Trim()
    if ($LASTEXITCODE -ne 0) { Log "distro probe failed: $probe" }

    # 2) keepalive：WSL 在最后一个客户端断开后会关掉发行版，systemd 跟着走。
    $keepalive = Get-CimInstance Win32_Process -Filter "Name='wsl.exe'" -ErrorAction SilentlyContinue |
        Where-Object { $_.CommandLine -match 'tail -f /dev/null' }
    if (-not $keepalive) {
        Start-Process -FilePath (Join-Path $env:SystemRoot 'System32\wsl.exe') `
            -ArgumentList '-d', 'Ubuntu', '-u', 'root', '-e', 'tail', '-f', '/dev/null' `
            -WindowStyle Hidden
        Log 'keepalive started'
        Start-Sleep -Seconds 3
    }

    # 3) 单元：没跑就 start（幂等）
    $state = (Wsl @('-d', 'Ubuntu', '-u', 'root', '-e', 'systemctl', 'is-active', 'stt-hub-worker')).Trim()
    if ($state -ne 'active') {
        Log "unit not active ($state) -> start"
        $null = Wsl @('-d', 'Ubuntu', '-u', 'root', '-e', 'systemctl', 'start', 'stt-hub-worker')
        Start-Sleep -Seconds 3
        $state = (Wsl @('-d', 'Ubuntu', '-u', 'root', '-e', 'systemctl', 'is-active', 'stt-hub-worker')).Trim()
    }
    Log "unit state: $state"

    # 4) 心跳自愈：单元 active 但如果心跳超过 120 秒没动，说明进程卡住了（假活）。
    $hb = Join-Path $env:LOCALAPPDATA 'stt-hub\worker-heartbeat.json'
    if (Test-Path $hb) {
        try {
            $doc = Get-Content $hb -Raw | ConvertFrom-Json
            $age = [int]([DateTimeOffset]::UtcNow.ToUnixTimeSeconds() - [int64]$doc.at)
            Log "heartbeat age: ${age}s (pid $($doc.pid), seq $($doc.seq))"
            if ($state -eq 'active' -and $age -gt 120) {
                Log 'heartbeat stale -> restart unit'
                $null = Wsl @('-d', 'Ubuntu', '-u', 'root', '-e', 'systemctl', 'restart', 'stt-hub-worker')
            }
        } catch { Log "heartbeat unreadable: $($_.Exception.Message)" }
    } else {
        Log 'heartbeat file missing'
    }
} catch {
    Log "error: $($_.Exception.Message)"
}

Log 'tick done'