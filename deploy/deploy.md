# Linux 服务器部署(systemd)

## 1. 编译打包(Windows 开发机上执行)

```powershell
.\build.ps1    # 产物: dist\qingguo-proxy.tar.gz(qingguo-proxy + qingguo-proxy.service + 本说明)
```

脚本执行完会打印后续 scp 与部署命令。ARM 服务器需手动:
`CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build`。

## 2. 上传并布置目录

约定目录 `/data/qingguo-proxy`,服务用户 `qingguo-proxy`(与 qingguo-proxy.service 一致):

```bash
# 开发机
scp dist\qingguo-proxy.tar.gz config.yaml root@服务器IP:/tmp/

# 服务器
sudo mkdir -p /data/qingguo-proxy
sudo tar -xzf /tmp/qingguo-proxy.tar.gz -C /data/qingguo-proxy/
sudo mv /data/qingguo-proxy/qingguo-proxy.service /etc/systemd/system/
sudo mv /tmp/config.yaml /data/qingguo-proxy/
sudo useradd -r -s /usr/sbin/nologin qingguo-proxy
sudo chown -R qingguo-proxy:qingguo-proxy /data/qingguo-proxy
sudo chmod 600 /data/qingguo-proxy/config.yaml   # 含 key/密码,别让其他用户读
```

目录结构(data/ 运行时自动创建):

```
/data/qingguo-proxy/
├── qingguo-proxy   # 二进制
├── config.yaml     # 配置
└── data/proxy.db   # 运行时生成
```

## 3. 启动并设置开机自启

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now qingguo-proxy

systemctl status qingguo-proxy
journalctl -u qingguo-proxy -f          # 实时日志
journalctl -u qingguo-proxy --since today
```

## 4. 验证

```bash
curl -x http://127.0.0.1:8080 https://httpbin.org/ip   # 出口为池内IP
curl http://127.0.0.1:8081/stats                       # 池状态(通道模式含通道利用率)
```

> 管理端口 8081 只绑 127.0.0.1,外网访问不到,这是有意的。
> 8080 代理端口若要给其他机器用,防火墙放行并限制来源(网关本身无鉴权):
> `sudo ufw allow from 192.168.1.0/24 to any port 8080`

## 5. 常用运维

```bash
sudo systemctl restart qingguo-proxy    # 改完 config.yaml 后重启生效
sudo systemctl stop qingguo-proxy
journalctl -u qingguo-proxy -n 200
```

## 更新版本

开发机 `.\build.ps1` 重新打包,上传覆盖后:

```bash
sudo tar -xzf /tmp/qingguo-proxy.tar.gz -C /data/qingguo-proxy/ qingguo-proxy
sudo systemctl restart qingguo-proxy
```

IP 池和使用统计都在 SQLite 里,重启/升级不丢。
