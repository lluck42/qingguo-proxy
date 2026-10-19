# Linux 服务器部署(systemd)

## 1. 交叉编译(在开发机/Windows Git Bash 上执行)

```bash
cd F:\html\https-proxy
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -ldflags "-s -w" -o gateway ./cmd/gateway
```

纯 Go 依赖(SQLite 驱动无 CGO),产物为静态二进制,任何 x86_64 Linux 可直接跑。
ARM 服务器把 `GOARCH=amd64` 换成 `GOARCH=arm64`。

## 2. 上传并布置目录

约定目录 `/opt/https-proxy`:

```bash
# 服务器上执行
sudo mkdir -p /opt/https-proxy/data
sudo useradd -r -s /usr/sbin/nologin https-proxy

# 开发机上传(或 scp)
# scp gateway config.yaml root@服务器:/opt/https-proxy/
# scp deploy/https-proxy.service root@服务器:/etc/systemd/system/

sudo chown -R https-proxy:https-proxy /opt/https-proxy
sudo chmod 600 /opt/https-proxy/config.yaml   # 含 key/密码,别让其他用户读
```

目录结构:

```
/opt/https-proxy/
├── gateway        # 二进制
├── config.yaml    # 配置(key/auth 已填好)
└── data/
    └── proxy.db   # 运行时生成
```

## 3. 启动并设置开机自启

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now https-proxy

# 查看状态/日志
systemctl status https-proxy
journalctl -u https-proxy -f          # 实时日志
journalctl -u https-proxy --since today
```

## 4. 验证

```bash
curl -x http://127.0.0.1:8080 https://httpbin.org/ip   # 出口为池内IP
curl http://127.0.0.1:8081/stats                       # 池状态
```

> 管理端口 8081 只绑 127.0.0.1,外网访问不到,这是有意的。
> 8080 代理端口若要给其他机器用,记得防火墙放行并限制来源 IP(网关本身无鉴权):
> `sudo ufw allow from 192.168.1.0/24 to any port 8080`

## 5. 常用运维命令

```bash
sudo systemctl restart https-proxy    # 改完 config.yaml 后重启生效
sudo systemctl stop https-proxy
journalctl -u https-proxy -n 200      # 最近200行
```

## 更新版本

开发机重新编译上传覆盖 `/opt/https-proxy/gateway`,然后:

```bash
sudo systemctl restart https-proxy
```

IP 池和使用统计都在 SQLite 里,重启/升级不丢。
