package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// 监听端口写死在代码里:config.yaml 里残留的 server 段不生效。
func TestListenAddrsAreFixed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("provider:\n  key: \"k\"\nserver:\n  proxy_addr: \":8080\"\n  admin_addr: \"127.0.0.1:8081\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := Load(path); err != nil {
		t.Fatal(err)
	}
	if ProxyAddr != ":4321" || AdminAddr != ":4322" {
		t.Fatalf("listen addrs = %q / %q, want :4321 / :4322", ProxyAddr, AdminAddr)
	}
}

// 弹性伸缩相关默认值;已废弃的提取参数(mode/channels/num/interval/min_available)残留不影响加载。
func TestPoolDefaultsAndStaleKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	body := "provider:\n  key: \"k\"\n  mode: channel\n  num: 4\n  interval: 30s\npool:\n  min_available: 1\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Pool.MaxIPs != 5 || cfg.Pool.ExpireMargin != 30*time.Second {
		t.Fatalf("pool defaults = %+v, want max_ips 5 / expire_margin 30s", cfg.Pool)
	}
	if cfg.Provider.APIURL != "https://share.proxy.qg.net/get" {
		t.Fatalf("api_url default = %q", cfg.Provider.APIURL)
	}

	if err := os.WriteFile(path, []byte("provider:\n  key: \"k\"\npool:\n  max_ips: 0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// max_ips: 0 视为未设置,填默认值
	if cfg, err := Load(path); err != nil || cfg.Pool.MaxIPs != 5 {
		t.Fatalf("max_ips 0: cfg=%+v err=%v", cfg.Pool, err)
	}
}
