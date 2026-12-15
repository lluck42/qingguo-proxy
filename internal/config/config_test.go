package config

import (
	"os"
	"path/filepath"
	"testing"
)

// 环境变量 ADMIN_ADDR 覆盖 yaml 里的 admin_addr(Docker 部署用);未设置时保持 yaml 值。
func TestAdminAddrEnvOverride(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("provider:\n  key: \"k\"\nserver:\n  admin_addr: \"127.0.0.1:8081\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	t.Setenv("ADMIN_ADDR", "") // 不受外部环境污染
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Server.AdminAddr; got != "127.0.0.1:8081" {
		t.Fatalf("without env: admin_addr = %q, want 127.0.0.1:8081", got)
	}

	t.Setenv("ADMIN_ADDR", "0.0.0.0:8081")
	cfg, err = Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Server.AdminAddr; got != "0.0.0.0:8081" {
		t.Fatalf("with env: admin_addr = %q, want 0.0.0.0:8081", got)
	}
}
