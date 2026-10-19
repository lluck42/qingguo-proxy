# build.ps1 — 编译 Linux 版网关并打包部署文件
# 用法: .\build.ps1
# 被执行策略拦截时: powershell -ExecutionPolicy Bypass -File build.ps1
# 注意: 本文件含中文,必须以 "UTF-8 with BOM" 保存,否则 PowerShell 5.1 会解析错乱

$ErrorActionPreference = "Stop"
Push-Location $PSScriptRoot
try {
    $env:CGO_ENABLED = "0"
    $env:GOOS = "linux"
    $env:GOARCH = "amd64"

    New-Item -ItemType Directory -Force dist | Out-Null

    Write-Host "==> 编译 linux/amd64 ..." -ForegroundColor Cyan
    go build -ldflags "-s -w" -o dist\gateway .\cmd\gateway
    if ($LASTEXITCODE -ne 0) { throw "编译失败" }

    # Windows 自带 bsdtar;PATH 里 Git Bash 的 GNU tar 会把 "F:" 当远程主机
    # 注意: bsdtar 的 -C 会真实切换目录,第二个 -C 必须用绝对路径
    & "$env:SystemRoot\System32\tar.exe" -czf dist\https-proxy.tar.gz -C dist gateway -C (Join-Path $PSScriptRoot "deploy") https-proxy.service deploy.md
    if ($LASTEXITCODE -ne 0) { throw "打包失败" }

    Write-Host "==> 部署包: dist\https-proxy.tar.gz (gateway + systemd unit + 说明)" -ForegroundColor Green
    Write-Host "    config.yaml 含密钥不打包,单独上传" -ForegroundColor Green
    Write-Host ""
    Write-Host "== 部署步骤 ==" -ForegroundColor Yellow
    Write-Host "  scp dist\https-proxy.tar.gz config.yaml root@服务器IP:/tmp/"
    Write-Host "  sudo mkdir -p /opt/https-proxy/data && sudo tar -xzf /tmp/https-proxy.tar.gz -C /opt/https-proxy/"
    Write-Host "  sudo mv /opt/https-proxy/https-proxy.service /etc/systemd/system/ && sudo mv /tmp/config.yaml /opt/https-proxy/"
    Write-Host "  sudo useradd -r -s /usr/sbin/nologin https-proxy && sudo chown -R https-proxy:https-proxy /opt/https-proxy"
    Write-Host "  sudo chmod 600 /opt/https-proxy/config.yaml"
    Write-Host "  sudo systemctl daemon-reload && sudo systemctl enable --now https-proxy"
    Write-Host "  journalctl -u https-proxy -f    # 出现'提取完成'即通"
    Write-Host ""
    Write-Host "  记得: 把服务器公网 IP 加入青果后台白名单!" -ForegroundColor Yellow
} finally {
    Pop-Location
}
