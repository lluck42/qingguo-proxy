package pool

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"https-proxy/internal/model"
	"https-proxy/internal/provider"
)

func newTestPool(t *testing.T) *Pool {
	t.Helper()
	cfg := Config{
		FetchInterval: time.Minute,
		MinAvailable:  3,
		ExpireMargin:  30 * time.Second,
	}
	return New(nil, cfg, slog.Default())
}

func seed(t *testing.T, p *Pool, ips ...model.ProxyIP) {
	t.Helper()
	p.merge(ips)
}

func ipAt(server string, ttl time.Duration) model.ProxyIP {
	return model.ProxyIP{Server: server, ExitIP: server, Deadline: time.Now().Add(ttl)}
}

func TestPickRoundRobin(t *testing.T) {
	p := newTestPool(t)
	seed(t, p, ipAt("10.0.0.1:1", time.Hour), ipAt("10.0.0.2:1", time.Hour), ipAt("10.0.0.3:1", time.Hour))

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
	p := newTestPool(t)
	// margin=30s,即将过期的不会被选中
	seed(t, p, ipAt("10.0.0.1:1", 10*time.Second), ipAt("10.0.0.2:1", time.Hour))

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

// 不做熔断:失败只计数,不影响分配。
func TestReportUseKeepsAvailable(t *testing.T) {
	p := newTestPool(t)
	seed(t, p, ipAt("10.0.0.1:1", time.Hour))

	for i := 0; i < 5; i++ {
		p.ReportUse("10.0.0.1:1", false)
	}
	if s, ok := p.Pick(); !ok || s != "10.0.0.1:1" {
		t.Fatalf("proxy should stay pickable after failures, got %q ok=%v", s, ok)
	}
	view := p.ListUnexpired(time.Now())
	if len(view) != 1 || view[0].Status != model.StatusAvailable || view[0].FailCount != 5 || view[0].FailTotal != 5 {
		t.Fatalf("view = %+v, want available with 5 failures", view)
	}

	p.ReportUse("10.0.0.1:1", true)
	if view := p.ListUnexpired(time.Now()); view[0].SuccessCount != 1 || view[0].FailCount != 0 {
		t.Fatalf("after success view = %+v, want 1 success and consecutive failures reset", view)
	}
}

func TestSweepRemovesExpired(t *testing.T) {
	p := newTestPool(t)
	seed(t, p, ipAt("10.0.0.1:1", -time.Minute), ipAt("10.0.0.2:1", time.Hour))

	// 过期项不会被分配
	if s, ok := p.Pick(); !ok || s != "10.0.0.2:1" {
		t.Fatalf("pick after sweep = %q ok=%v, want 10.0.0.2:1", s, ok)
	}
}

func TestMergeRefreshesDeadlineAndResetsFailures(t *testing.T) {
	p := newTestPool(t)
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

// 通道模式:/pool 返回青果侧维护的可用 IP 列表,每轮以它为准同步本地池:
// 列表里有的补进来,没返回的移除,不看空闲通道数。
func TestChannelModeSyncFromPool(t *testing.T) {
	var mu sync.Mutex
	var remote []string // 模拟青果侧当前可用的 server 列表
	var poolCalls, channelsCalls int
	var gotNum, gotDistinct string
	loc, _ := time.LoadLocation("Asia/Shanghai")

	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/channels":
			channelsCalls++
			// 通道全满:旧逻辑此时会跳过提取
			fmt.Fprint(w, `{"code":"SUCCESS","data":{"total":4,"idle":0},"request_id":"r"}`)
		case "/pool":
			poolCalls++
			gotNum = r.URL.Query().Get("num")
			gotDistinct = r.URL.Query().Get("distinct")
			dl := time.Now().Add(time.Hour).In(loc).Format("2006-01-02 15:04:05")
			var sb strings.Builder
			sb.WriteString(`{"code":"SUCCESS","data":[`)
			for i, s := range remote {
				if i > 0 {
					sb.WriteString(",")
				}
				fmt.Fprintf(&sb, `{"proxy_ip":%q,"server":%q,"area":"","isp":"","deadline":%q}`, s, s, dl)
			}
			sb.WriteString(`],"request_id":"r"}`)
			_, _ = w.Write([]byte(sb.String()))
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer api.Close()

	pc := provider.New(api.URL+"/pool", "k", 2, "", 0, true, 0)
	p := New(pc, Config{
		FetchInterval: time.Minute,
		MinAvailable:  1,
		ExpireMargin:  5 * time.Second,
		ChannelMode:   true,
		MaxFetch:      2,
	}, slog.Default())

	// 第 1 轮:通道全满(idle=0),青果持有 4 个 → 按通道总数要 4 个,全部同步进来(MaxFetch=2 不构成限制)
	mu.Lock()
	remote = []string{"10.0.0.1:80", "10.0.0.2:80", "10.0.0.3:80", "10.0.0.4:80"}
	mu.Unlock()
	if err := p.channelFetchOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if poolCalls != 1 {
		t.Fatalf("round1: poolCalls=%d, want 1", poolCalls)
	}
	if gotNum != "4" || gotDistinct != "" {
		t.Fatalf("/pool should ask for num=channel total and no distinct, got num=%q distinct=%q", gotNum, gotDistinct)
	}
	if total, idle, held, _ := p.ChannelStats(); total != 4 || held != 4 || idle != 0 {
		t.Fatalf("round1 stats = total %d idle %d held %d, want 4/0/4", total, idle, held)
	}

	// 第 2 轮:青果回收了 2 个、新增 1 个 → 本地跟着变成同样的 3 个
	mu.Lock()
	remote = []string{"10.0.0.2:80", "10.0.0.4:80", "10.0.0.5:80"}
	mu.Unlock()
	if err := p.channelFetchOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, _, held, _ := p.ChannelStats(); held != 3 {
		t.Fatalf("round2 held = %d, want 3", held)
	}
	for gone := 1; gone <= 3; gone += 2 {
		if _, ok := p.entries[fmt.Sprintf("10.0.0.%d:80", gone)]; ok {
			t.Errorf("10.0.0.%d:80 should have been removed from local pool", gone)
		}
	}
}
