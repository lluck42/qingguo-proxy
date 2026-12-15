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
	"https-proxy/internal/store"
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
		"proxy_addr", cfg.Server.ProxyAddr,
		"admin_addr", cfg.Server.AdminAddr,
		"db", cfg.Database.Path,
		"fetch_interval", cfg.Provider.Interval,
		"num", cfg.Provider.Num)

	st, err := store.Open(cfg.Database.Path)
	if err != nil {
		log.Error("打开数据库失败", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	channelMode := cfg.Provider.Mode == "channel"
	pc := provider.New(cfg.Provider.APIURL, cfg.Provider.Key, cfg.Provider.Num,
		cfg.Provider.Area, cfg.Provider.ISP, channelMode, cfg.Provider.DefaultTTL).
		WithPwd(cfg.Provider.AuthPass)
	pl := pool.New(st, pc, pool.Config{
		FetchInterval:    cfg.Provider.Interval,
		MinAvailable:     cfg.Pool.MinAvailable,
		ExpireMargin:     cfg.Pool.ExpireMargin,
		FailThreshold:    cfg.Checker.FailThreshold,
		ChannelMode:      channelMode,
		ChannelsFallback: cfg.Provider.Channels,
		MaxFetch:         cfg.Provider.Num,
	}, log)

	if channelMode {
		log.Info("提取模式:通道提取(按空闲通道自动补齐,通道满时跳过提取)")
	}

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

	ps := server.NewProxyServer(pl, cfg.Server.ProxyAddr, cfg.Provider.AuthUser, cfg.Provider.AuthPass, log)
	wg.Add(1)
	go func() { defer wg.Done(); ps.ListenAndServe(ctx) }()

	as := server.NewAdminServer(st, pl, cfg.Server.AdminAddr, log)
	wg.Add(1)
	go func() { defer wg.Done(); as.ListenAndServe(ctx) }()

	if cfg.Provider.AuthUser == "" {
		log.Info("上游认证模式:白名单(请确保本机公网 IP 已加入青果后台白名单,否则上游拨号会被拒)")
	} else {
		log.Info("上游认证模式:账密(网关连上游时自动携带 Proxy-Authorization,无需白名单)")
	}
	log.Info("网关已就绪")
	log.Info("使用方式: curl -x http://127.0.0.1" + cfg.Server.ProxyAddr + " https://httpbin.org/ip")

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
