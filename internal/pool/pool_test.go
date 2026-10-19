package pool

import (
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"https-proxy/internal/model"
	"https-proxy/internal/store"
)

func newTestPool(t *testing.T) (*Pool, *store.Store) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cfg := Config{
		FetchInterval: time.Minute,
		MinAvailable:  3,
		ExpireMargin:  30 * time.Second,
		FailThreshold: 3,
	}
	return New(st, nil, cfg, slog.Default()), st
}

func seed(t *testing.T, st *store.Store, ips ...model.ProxyIP) {
	t.Helper()
	if _, _, err := st.UpsertFresh(ips); err != nil {
		t.Fatal(err)
	}
}

func ipAt(server string, ttl time.Duration) model.ProxyIP {
	return model.ProxyIP{Server: server, ExitIP: server, Deadline: time.Now().Add(ttl)}
}

func TestPickRoundRobin(t *testing.T) {
	p, st := newTestPool(t)
	seed(t, st, ipAt("10.0.0.1:1", time.Hour), ipAt("10.0.0.2:1", time.Hour), ipAt("10.0.0.3:1", time.Hour))
	p.loadFromDB()

	counts := map[string]int{}
	for i := 0; i < 9; i++ {
		s, ok := p.Pick()
		if !ok {
			t.Fatalf("pick %d: no proxy", i)
		}
		counts[s]++
	}
	if len(counts) != 3 {
		t.Fatalf("expected 3 distinct proxies, got %v", counts)
	}
	for s, n := range counts {
		if n != 3 {
			t.Fatalf("proxy %s picked %d times, want 3", s, n)
		}
	}
}

func TestPickSkipsExpiringSoon(t *testing.T) {
	p, st := newTestPool(t)
	// margin=30s,即将过期的不会被选中
	seed(t, st, ipAt("10.0.0.1:1", 10*time.Second), ipAt("10.0.0.2:1", time.Hour))
	p.loadFromDB()

	for i := 0; i < 10; i++ {
		s, ok := p.Pick()
		if !ok {
			t.Fatal("expected pickable proxy")
		}
		if s != "10.0.0.2:1" {
			t.Fatalf("picked %s, want 10.0.0.2:1", s)
		}
	}
}

func TestReportUseDeadThenRevive(t *testing.T) {
	p, st := newTestPool(t)
	seed(t, st, ipAt("10.0.0.1:1", time.Hour))
	p.loadFromDB()

	for i := 0; i < 3; i++ {
		p.ReportUse("10.0.0.1:1", false)
	}
	if _, ok := p.Pick(); ok {
		t.Fatal("proxy should be dead after 3 consecutive failures")
	}
	rows, err := st.LoadByStatus(model.StatusDead)
	if err != nil || len(rows) != 1 {
		t.Fatalf("db should record dead, rows=%d err=%v", len(rows), err)
	}

	p.ReportUse("10.0.0.1:1", true)
	if s, ok := p.Pick(); !ok || s != "10.0.0.1:1" {
		t.Fatalf("proxy should revive on success, got %q ok=%v", s, ok)
	}
}

func TestSweepRemovesExpired(t *testing.T) {
	p, st := newTestPool(t)
	seed(t, st, ipAt("10.0.0.1:1", -time.Minute), ipAt("10.0.0.2:1", time.Hour))
	p.loadFromDB()

	n, err := st.SweepExpired(time.Now())
	if err != nil || n != 1 {
		t.Fatalf("SweepExpired n=%d err=%v, want 1", n, err)
	}
	// 内存侧在清扫循环中删除;这里直接验证 Pick 不会给出已过期项
	if s, ok := p.Pick(); !ok || s != "10.0.0.2:1" {
		t.Fatalf("pick after sweep = %q ok=%v, want 10.0.0.2:1", s, ok)
	}
}

func TestMergeRefreshesDeadlineAndResetsFailures(t *testing.T) {
	p, _ := newTestPool(t)
	p.merge([]model.ProxyIP{ipAt("10.0.0.1:1", time.Hour)})
	p.ReportUse("10.0.0.1:1", false)
	p.ReportUse("10.0.0.1:1", false)

	// 代理商重新分配:deadline 更新,连败清零
	p.merge([]model.ProxyIP{ipAt("10.0.0.1:1", 2*time.Hour)})
	if s, ok := p.Pick(); !ok || s != "10.0.0.1:1" {
		t.Fatalf("pick after merge = %q ok=%v", s, ok)
	}
	// 只失败一次不足以剔除(阈值3)
	p.ReportUse("10.0.0.1:1", false)
	if _, ok := p.Pick(); !ok {
		t.Fatal("one failure after refresh should not evict")
	}
}
