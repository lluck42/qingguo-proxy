# https-proxy — HTTPS 代理池网关

单二进制 Go 服务:通过青果 `/get` 按量提取短效代理 IP,在内存中维护带有效期的 IP 池(过期清扫),对外提供标准 HTTP 正向代理。客户端只需设置 `HTTPS_PROXY` 指向网关,每条连接分给池内最闲的上游代理。

```
客户端 ──CONNECT/HTTP──▶ 网关(:4321)──最闲优先──▶ 池内上游代理(青果IP) ──▶ 目标站点
                          ▲   │ 池内没有可用IP时按需提取
             /stats(:4322)│   ▼
                      内存池(有效期/在途连接/统计)
```

- **无流量不提取**:启动后池子为空,不调青果接口,不计费
- **有请求就补满**:第一条请求到来时一次提取到 `pool.max_ips` 个(默认 5,青果资源不足时有多少给多少),请求等这一次提取(约 1s)
- **连接分给最闲的 IP**:每条连接分给在途连接最少的可用 IP,并列时轮询
- **缩容靠到期**:IP 用到 `deadline` 后清除,没流量就不补,池子自然归零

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
| provider | 调青果 `/get` 按量提取 IP(`num`=差额,固定 `distinct=true`);`deadline`(北京时间)转 UTC;识别限频/key 失效等错误码 |
| pool | 内存池为权威状态(不落盘):按需提取(同一时刻只有一次提取,两次提取至少间隔 1s)、连接分给最闲的 IP、过期清扫(每10s)。不做失败剔除:失败只计数供展示 |
| checker | 定时经每个代理 GET 测试 URL,结果只计入统计 |
| server | CONNECT 隧道手写实现(Hijack + 双向透传,5 分钟无数据自动关闭);普通 HTTP 经 `http.Transport` 转发(按 上游×目标host 复用连接);所有未过期 IP 一律视为可用,转发失败不换 IP、不重试,直接把失败返回给客户端 |

### 分配规则

| 情况 | 动作 |
|---|---|
| 池里有可用 IP(剩余寿命 > `expire_margin`) | 分给在途连接最少的那个,不提取 |
| 没有可用 IP | 提取补满到 `max_ips`,请求等提取完成 |
| 提取失败、池子全空 | 退避重试(失败后 5s,限频到下一分钟),直到客户端断开;唯一会返回 503 的情况 |

- IP 提取后计费持续到 `deadline`(青果没有释放接口),所以缩容只做"到期不补",不提前淘汰
- 青果只给到一部分(不足 `max_ips`)时照常使用,只要还有可用 IP 就不会为了补满再调接口
- 同一客户端的多条连接会分散到不同出口 IP 上
- 隧道两个方向 5 分钟没有数据即关闭,处理客户端休眠/掉线造成的静默断线

### 生命周期

```
第一条请求 ──提取补满──▶ available(连接分给最闲的)──deadline 到──▶ 清除,不补
```

## 配置说明(config.yaml)

| 键 | 默认 | 说明 |
|---|---|---|
| `provider.key` | - | 青果 key;写入 config.yaml 即可,环境变量 `QGNET_KEY` 可选覆盖 |
| `provider.auth_user` / `auth_pass` | "" | 上游代理账密认证(青果 Authkey/Authpwd);白名单模式留空。`auth_pass` 同时作为提取接口的 `pwd` 参数,青果要求提取带 pwd 时必须填 |
| `provider.api_url` | `https://share.proxy.qg.net/get` | 按量提取接口;弹性计费只能用这个 |
| `pool.max_ips` | 5 | 同时持有的代理 IP 上限:有请求时一次提取补满到这里,没流量不补 |
| `pool.expire_margin` | 30s | 距 deadline 不足此值不再分配给新连接 |
| `checker.*` | - | 拨测开关/间隔/超时/URL/并发 |
| 监听端口(写死在代码里) | 4321 / 4322 | 正向代理 4321;状态接口 4322。配置文件里的 `server` 段不生效 |

## 管理接口

```bash
curl http://127.0.0.1:4322/stats   # {"available_now":可用IP数,"in_flight":在途连接总数,"unexpired":{...}}
curl http://127.0.0.1:4322/pool    # 每个IP的出口IP/地区/剩余有效期/在途连接数/成功率
```

## 构建与测试

```bash
go build -o bin/qingguo-proxy.exe ./cmd/qingguo-proxy
go test ./...
```

- 单测覆盖:青果 JSON/时区解析、`/get` 请求参数、错误码分类、弹性伸缩(首请求补满/最闲分配/到期不补/提取失败处理/资源不足)、CONNECT 隧道(含空闲超时)与 HTTP 转发全链路(内置假上游代理 + 假青果 API)。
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
docker compose down                 # 停止并删除容器(重启后池子为空,首个请求进来才提取)
```

- 镜像多阶段构建:编译用 `golang:1.25-alpine`,运行镜像只含二进制 + CA 根证书的 `alpine`,以非 root 用户运行。小内存(1G)机器上编译可能被 OOM 杀掉,可在本机 `docker compose build` 后 `docker save qingguo-proxy:latest | gzip > qingguo-proxy.tgz` 传上去 `docker load`。
- `config.yaml` 只读挂载进容器,不打进镜像(`.dockerignore` 已排除)。IP 池只在内存里,不挂载任何数据目录;容器重建后池子为空,有请求进来才提取,`/pool` 接口里的成功/失败统计从零开始。
- 监听端口写死在代码里:代理 4321、管理接口 4322,均监听所有网卡,`config.yaml` 无需(也不再支持)配置。

## 注意事项

- 网关本身无鉴权,`proxy_addr` 不要直接暴露公网;跨机器使用请配防火墙或前置鉴权。
- compose 默认把 4321/4322 发布到宿主机所有网卡,且 4321 没有鉴权。公网机器务必在云安全组限制来源,或把端口映射改成 `"127.0.0.1:4321:4321"` 只给本机用;Docker 发布的端口不受 ufw 等防火墙管理。
- 青果返回的 `server` 字段才是代理地址,`proxy_ip` 是真实出口 IP(已按此存储)。
- 第一条请求就会提取满 `max_ips` 个 IP 并计费到各自到期,即使之后只有一个客户端在用;想省费用就把 `pool.max_ips` 调小。
- 青果只给到一部分(不足 `max_ips`)时,只要还有可用 IP 就不会补;5 个 IP 同时提取、也会同时到期,流量持续时下一条请求要再等一次提取。
