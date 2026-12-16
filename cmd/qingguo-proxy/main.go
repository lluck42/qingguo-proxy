// https-proxy 网关入口:装配配置、存储、IP 池、拨测与两个 HTTP 服务。
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"https-proxy/internal/checker"
	"https-proxy/internal/config"
	"https-proxy/internal/pool"
	"https-proxy/internal/provider"
	"https-proxy/internal/server"
)

func main() {
	cfgPath := flag.String("config", "", "配置文件路径(默认: 当前目录 config.yaml,其次可执行文件同目录)")
	flag.Parse()

	path := *cfgPath
	if path == "" {
		path = config.DefaultPath()
		if path == "" {
			fmt.Fprintln(os.Stderr, "未找到 config.yaml(查找过:当前目录、可执行文件所在目录);用 -config 指定路径")
			os.Exit(1)
		}
	}

	cfg, err := config.Load(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "加载配置失败(%s): %v\n", path, err)
		os.Exit(1)
	}

	log := newLogger(cfg.Log.Level)
	slog.SetDefault(log)

	log.Info("启动 https-proxy 网关",
		"config", path,
		"proxy_addr", config.ProxyAddr,
		"admin_addr", config.AdminAddr,
		"max_ips", cfg.Pool.MaxIPs)

	pc := provider.New(cfg.Provider.APIURL, cfg.Provider.Key,
		cfg.Provider.Area, cfg.Provider.ISP, cfg.Provider.DefaultTTL).
		WithPwd(cfg.Provider.AuthPass)
	pl := pool.New(pc, pool.Config{
		MaxIPs:       cfg.Pool.MaxIPs,
		ExpireMargin: cfg.Pool.ExpireMargin,
	}, log)

	log.Info("提取模式:按量提取(无流量不提取;有请求时一次补满到 max_ips,连接分给最闲的 IP,IP 到期不补)")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); pl.Run(ctx) }()

	if cfg.Checker.Enabled {
		ck := checker.New(pl, checker.Config{
			Interval:    cfg.Checker.Interval,
			Timeout:     cfg.Checker.Timeout,
			URL:         cfg.Checker.URL,
			Concurrency: cfg.Checker.Concurrency,
			User:        cfg.Provider.AuthUser,
			Pass:        cfg.Provider.AuthPass,
		}, log)
		wg.Add(1)
		go func() { defer wg.Done(); ck.Run(ctx) }()
	}

	ps := server.NewProxyServer(pl, config.ProxyAddr, cfg.Provider.AuthUser, cfg.Provider.AuthPass, log)
	wg.Add(1)
	go func() { defer wg.Done(); ps.ListenAndServe(ctx) }()

	as := server.NewAdminServer(pl, config.AdminAddr, log)
	wg.Add(1)
	go func() { defer wg.Done(); as.ListenAndServe(ctx) }()

	if cfg.Provider.AuthUser == "" {
		log.Info("上游认证模式:白名单(请确保本机公网 IP 已加入青果后台白名单,否则上游拨号会被拒)")
	} else {
		log.Info("上游认证模式:账密(网关连上游时自动携带 Proxy-Authorization,无需白名单)")
	}
	log.Info("网关已就绪")
	log.Info("使用方式: curl -x http://127.0.0.1" + config.ProxyAddr + " https://httpbin.org/ip")

	<-ctx.Done()
	log.Info("收到退出信号,正在关闭...")
	wg.Wait()
	log.Info("已退出")
}

func newLogger(level string) *slog.Logger {
	var lv slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lv = slog.LevelDebug
	case "warn":
		lv = slog.LevelWarn
	case "error":
		lv = slog.LevelError
	default:
		lv = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: lv}))
}
