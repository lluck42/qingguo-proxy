package pool

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"https-proxy/internal/model"
	"https-proxy/internal/provider"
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

// 通道模式:空闲为 0 不调提取;空闲>0 按空闲数提取;IP 过期腾出通道后自动补齐。
func TestChannelModeFetch(t *testing.T) {
	var getCalls int
	var alive int32 = 0 // 模拟青果侧的在线 IP 数(占用通道数),初始通道全空闲
	nextID := int32(0)
	loc, _ := time.LoadLocation("Asia/Shanghai")
	mkIP := func(n int32) string { return fmt.Sprintf("10.0.0.%d:8080", n) }

	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/channels":
			fmt.Fprintf(w, `{"code":"SUCCESS","data":{"total":2,"idle":%d},"request_id":"r"}`, 2-atomic.LoadInt32(&alive))
		case "/get":
			if r.URL.Query().Get("distinct") != "true" {
				t.Errorf("channel mode should request distinct=true")
			}
			n, _ := strconv.Atoi(r.URL.Query().Get("num"))
			if m := int(2 - atomic.LoadInt32(&alive)); n > m { // 青果最多给空闲数
				n = m
			}
			var sb strings.Builder
			sb.WriteString(`{"code":"SUCCESS","data":[`)
			for i := 0; i < n; i++ {
				if i > 0 {
					sb.WriteString(",")
				}
				id := atomic.AddInt32(&nextID, 1)
				atomic.AddInt32(&alive, 1)
				fmt.Fprintf(&sb, `{"proxy_ip":%q,"server":%q,"area":"","isp":"","deadline":"%s"}`,
					mkIP(id), mkIP(id), time.Now().Add(time.Hour).In(loc).Format("2006-01-02 15:04:05"))
			}
			sb.WriteString(`],"request_id":"r"}`)
			getCalls++
			_, _ = w.Write([]byte(sb.String()))
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer api.Close()

	st, err := store.Open(filepath.Join(t.TempDir(), "ch.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	pc := provider.New(api.URL+"/get", "k", 5, "", 0, true, 0)
	p := New(st, pc, Config{
		FetchInterval: time.Minute,
		MinAvailable:  1,
		ExpireMargin:  5 * time.Second,
		FailThreshold: 3,
		ChannelMode:   true,
		MaxFetch:      5,
	}, slog.Default())

	// 第一轮:idle=2 → 提取 2 个(初始 alive=0,提完后青果侧占满)
	if err := p.channelFetchOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if getCalls != 1 {
		t.Fatalf("round1: getCalls=%d, want 1", getCalls)
	}
	if total, _, held, _ := p.ChannelStats(); total != 2 || held != 2 {
		t.Fatalf("round1 stats = total %d held %d, want 2/2", total, held)
	}

	// 第二轮:idle=0 → 跳过提取接口
	if err := p.channelFetchOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if getCalls != 1 {
		t.Fatalf("round2 should skip /get, getCalls=%d", getCalls)
	}

	// 一个 IP 过期(青果侧+本地同步释放),下轮自动补 1 个
	atomic.AddInt32(&alive, -1)
	p.mu.Lock()
	delete(p.entries, mkIP(1))
	for i, k := range p.order {
		if k == mkIP(1) {
			p.order = append(p.order[:i], p.order[i+1:]...)
		}
	}
	p.mu.Unlock()
	if err := p.channelFetchOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if getCalls != 2 {
		t.Fatalf("round3: getCalls=%d, want 2", getCalls)
	}
	if _, _, held, _ := p.ChannelStats(); held != 2 {
		t.Fatalf("round3 held = %d, want 2(补齐后)", held)
	}
}
