# 启动文档入库服务（Windows / PowerShell）
#
#   .\run.ps1            默认 8010 端口、2 个 worker 线程
#   .\run.ps1 -Port 8011 -Threads 4
#
# 为什么默认是 8010 而不是 8000：隔壁 llm-agent-lite 的 api.py 占了 8000，
# 两个项目同时开的时候会撞端口。想跟它对齐的话自己传 -Port 8000，但别同时开。
param(
    [int]$Port = 8010,
    [int]$Threads = 2
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

if (-not (Test-Path ".venv")) {
    Write-Host "未发现 .venv，直接使用当前 Python 环境" -ForegroundColor Yellow
}

$env:INGEST_THREADS = "$Threads"
$env:PYTHONIOENCODING = "utf-8"

# 端口被占就早点报，别等 uvicorn 抛一堆看不懂的错
# 用 TcpListener 试绑一下：不需要管理员权限，比 Get-NetTCPConnection 稳
$portFree = $false
try {
    $probe = New-Object System.Net.Sockets.TcpListener([System.Net.IPAddress]::Loopback, $Port)
    $probe.Start()
    $probe.Stop()
    $portFree = $true
} catch {
    $portFree = $false
}
if (-not $portFree) {
    Write-Host "端口 $Port 已被占用（很可能是 llm-agent-lite 的 api.py）。换一个：.\run.ps1 -Port 8011" -ForegroundColor Yellow
    exit 1
}

Write-Host "启动：http://127.0.0.1:$Port  （worker 线程 $Threads）" -ForegroundColor Cyan
python -m uvicorn app:app --host 127.0.0.1 --port $Port
