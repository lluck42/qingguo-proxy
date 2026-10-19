// Package checker 定时通过每个代理拨测目标 URL,把结果回报给池:
// 连续失败的代理会被剔除,恢复成功的自动回到可用集。
package checker

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"time"

	"https-proxy/internal/pool"
)

type Config struct {
	Interval    time.Duration
	Timeout     time.Duration
	URL         string
	Concurrency int
	User        string // 上游代理账密认证,空为白名单模式
	Pass        string
}

type Checker struct {
	cfg  Config
	pl   *pool.Pool
	log  *slog.Logger
}

func New(pl *pool.Pool, cfg Config, log *slog.Logger) *Checker {
	return &Checker{cfg: cfg, pl: pl, log: log}
}

// Run 阻塞拨测循环,直到 ctx 取消。
func (c *Checker) Run(ctx context.Context) {
	t := time.NewTicker(c.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.runOnce(ctx)
		}
	}
}

func (c *Checker) runOnce(ctx context.Context) {
	servers := c.pl.Servers()
	if len(servers) == 0 {
		return
	}
	start := time.Now()

	sem := make(chan struct{}, c.cfg.Concurrency)
	var wg sync.WaitGroup
	for _, s := range servers {
		wg.Add(1)
		go func(server string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			c.pl.ReportCheck(server, c.checkOne(ctx, server))
		}(s)
	}
	wg.Wait()
	c.log.Debug("拨测完成", "n", len(servers), "cost", time.Since(start).Round(time.Millisecond))
}

// checkOne 通过指定代理请求测试 URL,拿到任意 HTTP 响应即视为代理可用。
func (c *Checker) checkOne(ctx context.Context, server string) bool {
	proxyURL := &url.URL{Scheme: "http", Host: server}
	if c.cfg.User != "" {
		proxyURL.User = url.UserPassword(c.cfg.User, c.cfg.Pass)
	}
	client := &http.Client{
		Timeout:   c.cfg.Timeout,
		Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.cfg.URL, nil)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode < 500
}
