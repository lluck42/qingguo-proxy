# 构建阶段:静态编译,运行阶段不带 Go 工具链
FROM golang:1.25-alpine AS build
# 容器里连不上 proxy.golang.org(国内直接被拒),默认改走 goproxy.cn;海外可覆盖:
#   docker compose build --build-arg GOPROXY=https://proxy.golang.org,direct
ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY}
WORKDIR /src

# 先拷依赖清单:go.mod/go.sum 没变时这层直接命中缓存
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .
# CGO_ENABLED=0:sqlite 用的是纯 Go 驱动,产物不依赖动态库
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -ldflags "-s -w" -o /out/qingguo-proxy ./cmd/qingguo-proxy

# 运行阶段:alpine 图个带 shell 方便排障
# 根证书从构建阶段拷贝(调青果 API、拨测 URL 都走 HTTPS),不用再联网 apk add
FROM alpine:3.24
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/qingguo-proxy /app/qingguo-proxy
# data/ 交给应用用户:命名卷首次挂载会继承这个目录的属主
RUN mkdir -p /app/data && chown 10001:10001 /app/data
USER 10001:10001
WORKDIR /app
EXPOSE 4321 4322
ENTRYPOINT ["/app/qingguo-proxy"]
