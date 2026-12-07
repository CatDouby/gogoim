# gogoim 本地开发辅助脚本（PowerShell）
#
# 用法：
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/dev.ps1 start    # 启动 Redis（如需）+ user/im/gateway
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/dev.ps1 status   # 查看健康状态
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/dev.ps1 stop     # 停止全部服务（含脚本启动的 Redis）
#
# 说明：
#   - 使用 imconfig.dev.yml（内存存储，仅需 Redis；媒体消息另需 MinIO）；
#   - Redis 已在 127.0.0.1:6379 监听时不会重复启动；
#   - MinIO 不由此脚本启动：未启动时仅文本/群聊可用，图片/文件上传会返回错误；
#   - 可用 -RedisExe 指定本机 redis-server 路径。
[CmdletBinding()]
param(
    [Parameter(Position = 0)]
    [ValidateSet('start', 'stop', 'status')]
    [string]$Action = 'start',
    [string]$RedisExe = '',
    [switch]$SkipRedis
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

$env:GOFLAGS = '-mod=mod'
$env:GOCACHE = Join-Path $root '.gocache'
New-Item -ItemType Directory -Force $env:GOCACHE | Out-Null
$redisPidFile = Join-Path $env:GOCACHE 'dev-redis.pid'

# Test-Port 判断端口是否可连接。
function Test-Port([int]$port) {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $client.BeginConnect('127.0.0.1', $port, $null, $null)
        if (-not $iar.AsyncWaitHandle.WaitOne(400)) { return $false }
        $client.EndConnect($iar)
        return $true
    } catch {
        return $false
    } finally {
        $client.Close()
    }
}

# Wait-HTTP 轮询等待 HTTP 200。
function Wait-HTTP([string]$url, [int]$timeoutSec = 30) {
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    while ((Get-Date) -lt $deadline) {
        if (Get-Command curl.exe -ErrorAction SilentlyContinue) {
            $code = & curl.exe -s -o NUL -w "%{http_code}" --max-time 2 $url 2>$null
            if ($code -eq '200') { return $true }
        }
        Start-Sleep -Milliseconds 300
    }
    return $false
}

# Build-App 编译 app.exe。
function Build-App {
    Write-Host '编译 app.exe ...' -ForegroundColor Cyan
    & go build -o app.exe ./cmd/app
    if ($LASTEXITCODE -ne 0) { throw '编译失败' }
}

# Ensure-Redis 确保本机 Redis 可用。
function Ensure-Redis {
    if (Test-Port 6379) {
        Write-Host 'Redis 已在 127.0.0.1:6379 运行' -ForegroundColor Green
        return
    }
    if ($SkipRedis) { throw 'Redis 未运行且指定了 -SkipRedis' }
    $exe = $RedisExe
    if (-not $exe) {
        $cmd = Get-Command redis-server -ErrorAction SilentlyContinue
        if ($cmd) { $exe = $cmd.Source }
    }
    if (-not $exe) {
        throw '未找到 redis-server。请先启动 Redis（docker compose up -d redis）或用 -RedisExe 指定路径。'
    }
    $conf = Join-Path $env:GOCACHE 'redis-dev.conf'
    @"
port 6379
bind 127.0.0.1
save ""
appendonly no
"@ | Set-Content -Path $conf -Encoding ascii
    $proc = Start-Process -FilePath $exe -ArgumentList @($conf) -WindowStyle Hidden -PassThru
    $proc.Id | Set-Content -Path $redisPidFile
    for ($i = 0; $i -lt 50; $i++) {
        if (Test-Port 6379) { Write-Host 'Redis 已启动' -ForegroundColor Green; return }
        Start-Sleep -Milliseconds 200
    }
    throw 'Redis 启动失败（端口未监听）'
}

# Start-Services 启动三个服务。
function Start-Services {
    Build-App
    $services = @(
        @{ Name = 'user'; Url = 'http://127.0.0.1:8081/healthz' },
        @{ Name = 'im'; Url = 'http://127.0.0.1:8082/healthz' },
        @{ Name = 'gateway'; Url = 'http://127.0.0.1:8083/healthz' }
    )
    foreach ($svc in $services) {
        $log = Join-Path $env:GOCACHE ("dev-" + $svc.Name + ".log")
        $err = Join-Path $env:GOCACHE ("dev-" + $svc.Name + ".err")
        Start-Process -FilePath (Join-Path $root 'app.exe') `
            -ArgumentList @('-c', 'imconfig.dev.yml', 'service', 'start', $svc.Name) `
            -WorkingDirectory $root -WindowStyle Hidden `
            -RedirectStandardOutput $log -RedirectStandardError $err | Out-Null
        if (-not (Wait-HTTP $svc.Url 30)) { throw "服务 $($svc.Name) 启动失败，日志: $log" }
        Write-Host "$($svc.Name) 已就绪" -ForegroundColor Green
    }
    Write-Host ''
    Write-Host '演示页: http://127.0.0.1:8081/demo' -ForegroundColor Cyan
    Write-Host 'WebSocket: ws://127.0.0.1:8080/ws' -ForegroundColor Cyan
    Write-Host '管理密钥: dev-admin-key' -ForegroundColor DarkGray
    if (Get-Command curl.exe -ErrorAction SilentlyContinue) {
        $minioCode = & curl.exe -s -o NUL -w "%{http_code}" --max-time 2 'http://127.0.0.1:7000/minio/health/live' 2>$null
        if ($minioCode -eq '200') {
            Write-Host 'MinIO: 可用（图片/语音/文件消息）' -ForegroundColor Green
        } else {
            Write-Host 'MinIO: 未检测到（文本消息可用，媒体上传会失败；可启动 minio 或 docker compose up -d minio）' -ForegroundColor Yellow
        }
    }
}

# Stop-Services 停止三个服务与脚本启动的 Redis。
function Stop-Services {
    foreach ($name in @('gateway', 'im', 'user')) {
        if (Test-Path (Join-Path $root 'app.exe')) {
            & (Join-Path $root 'app.exe') -c imconfig.dev.yml service stop $name 2>$null | Out-Null
        }
    }
    if (Test-Path $redisPidFile) {
        $redisPid = [int](Get-Content $redisPidFile -Raw)
        try { Stop-Process -Id $redisPid -Force -ErrorAction Stop; Write-Host "已停止 Redis (pid=$redisPid)" } catch { }
        Remove-Item $redisPidFile -ErrorAction SilentlyContinue
    }
}

switch ($Action) {
    'start' {
        Ensure-Redis
        Start-Services
    }
    'stop' {
        Stop-Services
        Write-Host '已停止 dev 环境'
    }
    'status' {
        foreach ($item in @(@('user', 'http://127.0.0.1:8081/healthz'), @('im', 'http://127.0.0.1:8082/healthz'), @('gateway', 'http://127.0.0.1:8083/healthz'))) {
            $name = $item[0]; $url = $item[1]
            if (Get-Command curl.exe -ErrorAction SilentlyContinue) {
                $body = & curl.exe -s --max-time 2 $url 2>$null
            } else {
                $body = ''
            }
            Write-Host "$name -> $body"
        }
        if (Get-Command curl.exe -ErrorAction SilentlyContinue) {
            $minioCode = & curl.exe -s -o NUL -w "%{http_code}" --max-time 2 'http://127.0.0.1:7000/minio/health/live' 2>$null
            Write-Host "minio -> http=$minioCode"
        }
    }
}
