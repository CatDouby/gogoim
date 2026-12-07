# gogoim 验收脚本（PowerShell）
#
# 默认流程：离线环境变量 → gofmt 检查 → go vet → go build → go test → go test -race → 注释检查。
# 加 -Demo 会额外启动本地 dev 服务（内存存储 + 本机 Redis）并跑真实进程系统测试。
#
# 示例：
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/acceptance.ps1
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/acceptance.ps1 -Demo
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/acceptance.ps1 -Demo -SkipRace
[CmdletBinding()]
param(
    [switch]$SkipTests,
    [switch]$SkipRace,
    [switch]$Demo,
    [switch]$AllowNetwork,
    [string]$RedisHost = '127.0.0.1',
    [int]$RedisPort = 6379
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

if (-not $AllowNetwork) {
    # 本仓库依赖已全部在本地 module cache 中，离线即可完成构建与测试。
    $env:GOPROXY = 'off'
    $env:GOSUMDB = 'off'
}
$env:GOFLAGS = '-mod=mod'
$env:GOCACHE = Join-Path $root '.gocache'
New-Item -ItemType Directory -Force $env:GOCACHE | Out-Null

$script:failed = $false

# Step 打印步骤标题。
function Step([string]$name) {
    Write-Host ""
    Write-Host "==> $name" -ForegroundColor Cyan
}

# Run 执行外部命令并在失败时终止。
function Run([string]$exe, [string[]]$arguments) {
    Write-Host "    $exe $($arguments -join ' ')" -ForegroundColor DarkGray
    & $exe @arguments
    if ($LASTEXITCODE -ne 0) {
        throw "命令失败（exit=$LASTEXITCODE）: $exe $($arguments -join ' ')"
    }
}

# Test-Port 判断 TCP 端口是否可连接。
function Test-Port([string]$hostName, [int]$port, [int]$timeoutMs = 500) {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $client.BeginConnect($hostName, $port, $null, $null)
        if (-not $iar.AsyncWaitHandle.WaitOne($timeoutMs)) { return $false }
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
        } else {
            try {
                $resp = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 2
                if ($resp.StatusCode -eq 200) { return $true }
            } catch { }
        }
        Start-Sleep -Milliseconds 300
    }
    return $false
}

try {
    Step '检查 gofmt（有未格式化文件即失败）'
    $unformatted = & gofmt -l cmd internal app test tools
    if ($unformatted) {
        $unformatted | ForEach-Object { Write-Host "    未格式化: $_" -ForegroundColor Yellow }
        throw '存在未格式化的 Go 文件，请执行 gofmt -w cmd internal app test tools'
    }
    Write-Host '    gofmt 通过'

    Step 'go vet ./...'
    Run 'go' @('vet', './...')

    Step 'go build ./...'
    Run 'go' @('build', './...')

    if (-not $SkipTests) {
        Step 'go test ./...'
        Run 'go' @('test', './...', '-timeout', '180s')
    }

    if (-not $SkipRace) {
        Step 'go test -race ./...'
        Run 'go' @('test', '-race', './...', '-timeout', '300s')
    }

    Step '函数注释检查'
    Run 'go' @('run', './tools/commentlint')

    if ($Demo) {
        Step '启动本地 dev 服务并运行真实进程系统测试'
        if (-not (Test-Port $RedisHost $RedisPort)) {
            throw "Redis $RedisHost`:$RedisPort 不可用。请先启动 Redis：docker compose up -d redis，或运行本机 redis-server。"
        }
        Run 'go' @('build', '-o', 'app.exe', './cmd/app')

        $services = @(
            @{ Name = 'user'; Port = 8081; Url = 'http://127.0.0.1:8081/healthz' },
            @{ Name = 'im'; Port = 8082; Url = 'http://127.0.0.1:8082/healthz' },
            @{ Name = 'gateway'; Port = 8083; Url = 'http://127.0.0.1:8083/healthz' }
        )
        foreach ($svc in $services) {
            $out = Join-Path $env:GOCACHE ("accept-" + $svc.Name + ".log")
            $err = Join-Path $env:GOCACHE ("accept-" + $svc.Name + ".err")
            Start-Process -FilePath (Join-Path $root 'app.exe') `
                -ArgumentList @('-c', 'imconfig.dev.yml', 'service', 'start', $svc.Name) `
                -WorkingDirectory $root -WindowStyle Hidden `
                -RedirectStandardOutput $out -RedirectStandardError $err | Out-Null
            if (-not (Wait-HTTP $svc.Url 30)) {
                throw "服务 $($svc.Name) 未在 30 秒内就绪，日志见 $out"
            }
            Write-Host "    $($svc.Name) 已就绪: $($svc.Url)"
        }

        $env:GOGOIM_SYSTEM = '1'
        # 检测 MinIO：健康则启用媒体链路测试（上传/签名 URL/下载），否则只跑文本链路。
        $minioHealthUrl = $env:GOGOIM_MINIO_HEALTH
        if (-not $minioHealthUrl) { $minioHealthUrl = 'http://127.0.0.1:7000/minio/health/live' }
        $minioReady = $false
        if (Get-Command curl.exe -ErrorAction SilentlyContinue) {
            $minioCode = & curl.exe -s -o NUL -w "%{http_code}" --max-time 3 $minioHealthUrl 2>$null
            $minioReady = ($minioCode -eq '200')
        }
        if ($minioReady) {
            $env:GOGOIM_SYSTEM_MEDIA = '1'
            Write-Host "    MinIO 可用，已启用媒体链路测试: $minioHealthUrl" -ForegroundColor Green
        } else {
            Remove-Item Env:GOGOIM_SYSTEM_MEDIA -ErrorAction SilentlyContinue
            Write-Host "    MinIO 不可用（$minioHealthUrl），跳过媒体链路测试" -ForegroundColor Yellow
        }
        try {
            Run 'go' @('test', './test/e2e', '-run', 'TestSystemDemo', '-v', '-count=1', '-timeout', '120s')
        } finally {
            Remove-Item Env:GOGOIM_SYSTEM -ErrorAction SilentlyContinue
            Remove-Item Env:GOGOIM_SYSTEM_MEDIA -ErrorAction SilentlyContinue
            foreach ($svc in $services) {
                & (Join-Path $root 'app.exe') -c imconfig.dev.yml service stop $svc.Name | Out-Null
            }
        }
    }

    Write-Host ""
    Write-Host "验收通过 ✅" -ForegroundColor Green
    exit 0
} catch {
    Write-Host ""
    Write-Host "验收失败 ❌ $($_.Exception.Message)" -ForegroundColor Red
    exit 1
}
