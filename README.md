# https-proxy — HTTPS 代理池网关

单二进制 Go 服务:定时从青果代理(按量提取)拉取短效代理 IP,维护带有效期的 IP 池(SQLite 持久化 + 主动拨测剔除),对外提供标准 HTTP 正向代理。客户端只需设置 `HTTPS_PROXY` 指向网关,出口流量自动经池内代理轮询转发。

```
客户端 ──CONNECT/HTTP──▶ 网关(:4321)──轮询选择──▶ 池内上游代理(青果IP) ──▶ 目标站点
                          ▲   │
             /stats(:4322)│   ▼
                        SQLite(有效期/统计) + 拨测(定时经代理访问测试URL)
```

## 快速开始

```bash
# 1. 把青果 key(和账密,如启用)写进 config.yaml
#    provider:
#      key: "你的青果key"
#      auth_user: ""     # 账密模式才填;白名单模式留空
#      auth_pass: ""

# 2. 启动(配置默认找当前目录的 config.yaml,其次找可执行文件同目录,无需 -config 指定)
go run ./cmd/qingguo-proxy
# 或直接跑编译好的: .\bin\qingguo-proxy.exe

# 3. 使用
curl -x http://127.0.0.1:4321 https://httpbin.org/ip   # 出口IP来自池内代理
```

> **上游认证二选一**:
> - **白名单模式**(默认):把网关所在机器的公网 IP 加入青果后台白名单;
> - **账密模式**:在青果后台开启账密认证,把账号密码填到 `provider.auth_user/auth_pass`,网关连上游时自动带 `Proxy-Authorization`。
>
> 密钥写在 config.yaml 即可(该文件已在 .gitignore 中,不会被提交);环境变量 `QGNET_KEY` 仍可作为可选覆盖。模板见 `config.example.yaml`。

## 工作机制

| 组件 | 职责 |
|---|---|
| provider | 调青果 API 提取 IP;`deadline`(北京时间)转 UTC;识别限频/通道占满/key 失效等错误码;`/channels` 查通道占用 |
| pool | 内存池为权威状态:轮询选择(固定顺序保证均匀)、过期清扫(每10s,留 30s 余量)、低水位补拉(仍受提取间隔节流)、失败熔断/恢复 |
| store | GORM + SQLite(glebarez 纯 Go 驱动,免 CGO);重启恢复可用 IP,累计成功率统计 |
| checker | 定时经每个代理 GET 测试 URL,连续失败达阈值剔除路由,恢复成功自动回池 |
| server | CONNECT 隧道手写实现(Hijack + 双向透传);普通 HTTP 经 `http.Transport` 转发(按 上游×目标host 复用连接);失败自动换下一个上游重试一次 |

### 两种提取模式(provider.mode)

- **channel(通道提取,推荐)**:`api_url` 用 `/pool`,它返回青果侧维护的"当前可用 IP 列表"(已提取的 IP 在生命周期内可重复返回)。每轮按通道总数调一次,以返回列表为准同步本地池:有的补进来、没返回的移除。通道满时本地照样能拿回已有 IP,容器重建后也能自动恢复。`channels: 0` 自动查询通道总数。
  - 注意青果机制:短效 IP **不能提前释放**,坏 IP 也会占住通道直到自然过期,过期后下一轮自动补新。
- **留空(固定节奏)**:每 `interval` 秒固定提 `num` 个,适合均匀/按量提取套餐。

### 生命周期

```
提取(定时+低水位补拉/通道空闲补齐) ──▶ available ──deadline到──▶ expired(剔除)
                                │  ▲
                        连续失败≥3│  │拨测/使用成功
                                ▼  │
                              dead ──→ 代理商重新分配(deadline更新)─→ available
```

## 配置说明(config.yaml)

| 键 | 默认 | 说明 |
|---|---|---|
| `provider.key` | - | 青果 key;写入 config.yaml 即可,环境变量 `QGNET_KEY` 可选覆盖 |
| `provider.auth_user` / `auth_pass` | "" | 上游代理账密认证(青果 Authkey/Authpwd);白名单模式留空。`auth_pass` 同时作为提取接口的 `pwd` 参数,青果要求提取带 pwd 时必须填 |
| `provider.num` | 5 | 每次提取个数 |
| `provider.interval` | 30s | 提取间隔;须满足 60次/分钟 API 限制与套餐每分钟配额 |
| `pool.min_available` | 3 | 可用数低于此值触发补拉 |
| `pool.expire_margin` | 30s | 距 deadline 不足此值不再分配新请求 |
| `checker.*` | - | 拨测开关/间隔/超时/URL/失败阈值/并发 |
| 监听端口(写死在代码里) | 4321 / 4322 | 正向代理 4321;状态接口 4322。配置文件里的 `server` 段不生效 |
| `database.path` | data/proxy.db | SQLite 路径 |

## 管理接口

```bash
curl http://127.0.0.1:4322/stats   # {"available_now":N,"unexpired":{"available":N,"dead":M}}
curl http://127.0.0.1:4322/pool    # 每个IP的出口IP/地区/剩余有效期/成功率
```

## 构建与测试

```bash
go build -o bin/qingguo-proxy.exe ./cmd/qingguo-proxy
go test ./...
```

- 单测覆盖:青果 JSON/时区解析、错误码分类、轮询均匀性、过期/熔断/恢复状态机、CONNECT 隧道与 HTTP 转发全链路(内置假上游代理 + 假青果 API)。
- 时区:内嵌 `time/tzdata`,Windows 无系统时区库也能正确解析北京时间。

## 服务器部署(Docker Compose)

服务器上装好 Docker(含 compose 插件),把项目目录和 `config.yaml` 传上去即可:

```bash
# 1. 构建镜像并启动(进程挂了自动拉起;开机自启依赖 docker 服务本身开机自启)
docker compose up -d --build

# 2. 验证
curl http://127.0.0.1:4322/stats
curl -x http://127.0.0.1:4321 https://httpbin.org/ip
```

常用运维:

```bash
docker compose logs -f --tail 200   # 实时日志
docker compose restart              # 改完 config.yaml 后重启生效
docker compose up -d --build        # 更新版本:传上新代码后重新构建
docker compose down                 # 停止并删除容器(IP 池记录随之清空,重启后重新提取)
```

- 镜像多阶段构建:编译用 `golang:1.25-alpine`,运行镜像只含二进制 + CA 根证书的 `alpine`,以非 root 用户运行。小内存(1G)机器上编译可能被 OOM 杀掉,可在本机 `docker compose build` 后 `docker save qingguo-proxy:latest | gzip > qingguo-proxy.tgz` 传上去 `docker load`。
- `config.yaml` 只读挂载进容器,不打进镜像(`.dockerignore` 已排除)。SQLite(`data/proxy.db`)存在容器内部,不挂载宿主机目录:重建容器后重新提取 IP 即可;如需保留,挂载目录后要先 `chown -R 10001:10001`,否则容器内无写权限、启动报 `unable to open database file`。
- 监听端口写死在代码里:代理 4321、管理接口 4322,均监听所有网卡,`config.yaml` 无需(也不再支持)配置。

## 注意事项

- 网关本身无鉴权,`proxy_addr` 不要直接暴露公网;跨机器使用请配防火墙或前置鉴权。
- compose 默认把 4321/4322 发布到宿主机所有网卡,且 4321 没有鉴权。公网机器务必在云安全组限制来源,或把端口映射改成 `"127.0.0.1:4321:4321"` 只给本机用;Docker 发布的端口不受 ufw 等防火墙管理。
- 青果返回的 `server` 字段才是代理地址,`proxy_ip` 是真实出口 IP(已按此存储)。
- 每分钟提取配额用尽时(`EXTRACT_LIMIT_EXCEEDED`)自动退避到下一分钟边界。
