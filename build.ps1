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
    go build -ldflags "-s -w" -o dist\qingguo-proxy .\cmd\qingguo-proxy
    if ($LASTEXITCODE -ne 0) { throw "编译失败" }

    # 先把部署文件归集到 dist,再单一 -C 打包(多级 -C 切目录语义易踩坑)
    # Windows 自带 bsdtar;PATH 里 Git Bash 的 GNU tar 会把 "F:" 当远程主机
    Copy-Item deploy\qingguo-proxy.service, deploy\deploy.md dist\ -Force
    & "$env:SystemRoot\System32\tar.exe" -czf dist\qingguo-proxy.tar.gz -C dist qingguo-proxy qingguo-proxy.service deploy.md
    if ($LASTEXITCODE -ne 0) { throw "打包失败" }

    Write-Host "==> 部署包: dist\qingguo-proxy.tar.gz (qingguo-proxy + qingguo-proxy.service + 说明)" -ForegroundColor Green
    Write-Host "    config.yaml 含密钥不打包,单独上传" -ForegroundColor Green
    Write-Host ""
    Write-Host "== 部署步骤 ==" -ForegroundColor Yellow
    Write-Host "  scp dist\qingguo-proxy.tar.gz config.yaml root@服务器IP:/tmp/"
    Write-Host "  sudo mkdir -p /data/qingguo-proxy && sudo tar -xzf /tmp/qingguo-proxy.tar.gz -C /data/qingguo-proxy/"
    Write-Host "  sudo mv /data/qingguo-proxy/qingguo-proxy.service /etc/systemd/system/ && sudo mv /tmp/config.yaml /data/qingguo-proxy/"
    Write-Host "  sudo useradd -r -s /usr/sbin/nologin qingguo-proxy"
    Write-Host "  sudo chown -R qingguo-proxy:qingguo-proxy /data/qingguo-proxy && sudo chmod 600 /data/qingguo-proxy/config.yaml"
    Write-Host "  sudo systemctl daemon-reload && sudo systemctl enable --now qingguo-proxy"
    Write-Host "  journalctl -u qingguo-proxy -f    # 出现'提取完成'即通"
    Write-Host ""
    Write-Host "  记得: 把服务器公网 IP 加入青果后台白名单!" -ForegroundColor Yellow
} finally {
    Pop-Location
}
