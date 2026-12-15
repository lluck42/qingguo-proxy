package config

import (
	"os"
	"path/filepath"
	"testing"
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
