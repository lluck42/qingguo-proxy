package pool

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"https-proxy/internal/model"
	"https-proxy/internal/provider"
)

// fakeAPI 模拟青果 /get:按 num 返回对应数量的新 server,并记录每次请求的 num。
// fail=true 返回错误码;short=true 只返回 1 个(模拟资源不足)。
type fakeAPI struct {
	mu     sync.Mutex
	calls  int
	issued int
	nums   []int
	fail   bool
	empty  bool
	short  bool
}

func newFakePool(t *testing.T, maxIPs int) (*Pool, *fakeAPI) {
	t.Helper()
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	api := &fakeAPI{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		api.mu.Lock()
		defer api.mu.Unlock()
		api.calls++
		n, _ := strconv.Atoi(r.URL.Query().Get("num"))
		api.nums = append(api.nums, n)
		switch {
		case api.fail:
			fmt.Fprint(w, `{"code":"NO_RESOURCE_FOUND","request_id":"r"}`)
			return
		case api.empty:
			fmt.Fprint(w, `{"code":"SUCCESS","data":[],"request_id":"r"}`)
			return
		case api.short:
			n = 1
		}
		dl := time.Now().Add(time.Hour).In(loc).Format("2006-01-02 15:04:05")
		var sb []byte
		sb = append(sb, `{"code":"SUCCESS","data":[`...)
		for i := 0; i < n; i++ {
			api.issued++
			if i > 0 {
				sb = append(sb, ',')
			}
			s := fmt.Sprintf(`{"proxy_ip":"10.0.0.1","server":"10.0.0.1:%d","area":"","isp":"","deadline":"%s"}`, api.issued, dl)
			sb = append(sb, s...)
		}
		sb = append(sb, `],"request_id":"r"}`...)
		_, _ = w.Write(sb)
	}))
	t.Cleanup(srv.Close)

	pc := provider.New(srv.URL, "k", "", 0, 0)
	p := New(pc, Config{MaxIPs: maxIPs, ExpireMargin: 30 * time.Second}, slog.Default())
	return p, api
}

func (a *fakeAPI) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calls
}

func (a *fakeAPI) lastNum() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.nums[len(a.nums)-1]
}

func (a *fakeAPI) set(fail, empty, short bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.fail, a.empty, a.short = fail, empty, short
}

func ipAt(server string, ttl time.Duration) model.ProxyIP {
	return model.ProxyIP{Server: server, ExitIP: server, Deadline: time.Now().Add(ttl)}
}

func acquire(t *testing.T, p *Pool) *Lease {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	l, err := p.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	return l
}

func inFlight(p *Pool) map[string]int64 {
	out := map[string]int64{}
	for _, v := range p.ListUnexpired(time.Now()) {
		out[v.Server] = v.InFlight
	}
	return out
}

// 没有流量就不提取:启动、清扫都不会调青果接口。
func TestNoTrafficNoFetch(t *testing.T) {
	p, api := newFakePool(t, 5)
	p.sweep(time.Now())
	p.sweep(time.Now())
	if n := api.count(); n != 0 {
		t.Fatalf("idle pool made %d fetch calls, want 0", n)
	}
	if len(p.Servers()) != 0 || p.AvailableCount() != 0 {
		t.Fatal("idle pool should be empty")
	}
}

// 第一条请求到来:一次提取补满到上限,之后的连接直接用池里的 IP。
func TestFirstRequestFillsToMax(t *testing.T) {
	p, api := newFakePool(t, 3)

	a := acquire(t, p)
	if n := api.count(); n != 1 {
		t.Fatalf("fetch calls = %d, want 1", n)
	}
	if got := api.lastNum(); got != 3 {
		t.Fatalf("requested num = %d, want 3 (MaxIPs)", got)
	}
	if len(p.Servers()) != 3 {
		t.Fatalf("held = %d, want 3", len(p.Servers()))
	}

	b := acquire(t, p)
	if n := api.count(); n != 1 {
		t.Fatalf("fetch calls = %d after pool is full, want 1", n)
	}
	if a.Server() == b.Server() {
		t.Fatalf("two connections landed on the same IP %s, want the least busy one", a.Server())
	}
}

// 连接分给在途最少的 IP:并发连接均匀摊到池内所有 IP 上。
func TestLeastBusyDistribution(t *testing.T) {
	p, _ := newFakePool(t, 3)
	var leases []*Lease
	for i := 0; i < 9; i++ {
		leases = append(leases, acquire(t, p))
	}
	got := inFlight(p)
	if len(got) != 3 {
		t.Fatalf("spread over %d IPs, want 3", len(got))
	}
	for s, n := range got {
		if n != 3 {
			t.Fatalf("IP %s has %d in-flight, want 3", s, n)
		}
	}
	// 释放两个后,新连接优先落到变闲的那个 IP 上
	a, b := leases[0], leases[1]
	a.Release()
	a.Release() // 重复释放只生效一次
	b.Release()
	c := acquire(t, p)
	c.Release()
	for s, n := range inFlight(p) {
		want := int64(3)
		if s == a.Server() || s == b.Server() {
			want = 2
		}
		if n != want {
			t.Fatalf("IP %s has %d in-flight, want %d", s, n, want)
		}
	}
}

// 没流量时不补:IP 到期被清除,不触发提取;下一条请求到来才再次补满。
func TestExpiryNoRefill(t *testing.T) {
	p, api := newFakePool(t, 3)
	l := acquire(t, p)
	l.Release()

	p.sweep(time.Now().Add(2 * time.Hour))
	if len(p.Servers()) != 0 {
		t.Fatal("expired IPs should be swept")
	}
	if n := api.count(); n != 1 {
		t.Fatalf("sweep triggered a fetch (calls = %d), want none", n)
	}

	acquire(t, p)
	if n := api.count(); n != 2 {
		t.Fatalf("fetch calls = %d after next request, want 2", n)
	}
}

// 临近过期的 IP 不分给新连接;全是临期的才顶上。
func TestExpiringSoonSkipped(t *testing.T) {
	p, api := newFakePool(t, 5)
	p.merge([]model.ProxyIP{ipAt("10.0.0.1:1", 10*time.Second), ipAt("10.0.0.2:1", time.Hour)})

	for i := 0; i < 5; i++ {
		if l := acquire(t, p); l.Server() != "10.0.0.2:1" {
			t.Fatalf("picked %s, want the long-lived 10.0.0.2:1", l.Server())
		}
	}
	p.merge([]model.ProxyIP{ipAt("10.0.0.3:1", -time.Minute)})
	p.mu.Lock()
	delete(p.entries, "10.0.0.2:1")
	p.order = p.order[:1]
	p.mu.Unlock()
	// 只剩临期的 10.0.0.1:1:直接顶上,不等提取
	if l := acquire(t, p); l.Server() != "10.0.0.1:1" {
		t.Fatalf("picked %s, want expiring 10.0.0.1:1 as last resort", l.Server())
	}
	if n := api.count(); n != 0 {
		t.Fatalf("fetch calls = %d, want 0", n)
	}
}

// 池子全空且提取失败:请求一直等,直到客户端断开(ctx 结束);退避期间不重复调接口。
func TestFetchFailureEmptyPoolWaitsForClient(t *testing.T) {
	p, api := newFakePool(t, 3)
	api.set(true, false, false)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := p.Acquire(ctx); err == nil {
		t.Fatal("expected error when client gives up")
	}
	if n := api.count(); n != 1 {
		t.Fatalf("fetch calls = %d during backoff, want 1", n)
	}
	if len(p.Servers()) != 0 {
		t.Fatal("failed fetch must not add anything")
	}
}

// 青果资源不足只给到一部分:照常使用,不为了补满反复调接口。
func TestShortSupplyIsUsedAsIs(t *testing.T) {
	p, api := newFakePool(t, 3)
	api.set(false, false, true)

	l := acquire(t, p)
	if n := api.count(); n != 1 {
		t.Fatalf("fetch calls = %d, want 1", n)
	}
	if len(p.Servers()) != 1 {
		t.Fatalf("held = %d, want 1", len(p.Servers()))
	}
	for i := 0; i < 3; i++ {
		if x := acquire(t, p); x.Server() != l.Server() {
			t.Fatal("only IP should be reused")
		}
	}
	if n := api.count(); n != 1 {
		t.Fatalf("fetch calls = %d, want 1 (no top-up while an IP is usable)", n)
	}
}

// 不做熔断:失败只计数,不影响分配。
func TestReportUseKeepsAvailable(t *testing.T) {
	p, _ := newFakePool(t, 1)
	l := acquire(t, p)
	for i := 0; i < 5; i++ {
		p.ReportUse(l.Server(), false)
	}
	if x := acquire(t, p); x.Server() != l.Server() {
		t.Fatal("proxy should stay usable after failures")
	}
	view := p.ListUnexpired(time.Now())
	v := view[0]
	for _, e := range view {
		if e.Server == l.Server() {
			v = e
		}
	}
	if v.Status != model.StatusAvailable || v.FailCount != 5 || v.FailTotal != 5 {
		t.Fatalf("view = %+v, want available with 5 failures", v)
	}
	p.ReportUse(l.Server(), true)
	for _, e := range p.ListUnexpired(time.Now()) {
		if e.Server == l.Server() && (e.SuccessCount != 1 || e.FailCount != 0) {
			t.Fatalf("after success view = %+v, want 1 success and failures reset", e)
		}
	}
}

func TestMergeRefreshesDeadlineAndResetsFailures(t *testing.T) {
	p, _ := newFakePool(t, 5)
	p.merge([]model.ProxyIP{ipAt("10.0.0.1:1", time.Hour)})
	p.ReportUse("10.0.0.1:1", false)
	p.ReportUse("10.0.0.1:1", false)

	// 代理商重新分配:deadline 更新,连败清零
	p.merge([]model.ProxyIP{ipAt("10.0.0.1:1", 2*time.Hour)})
	view := p.ListUnexpired(time.Now())
	if len(view) != 1 || view[0].FailCount != 0 || view[0].FailTotal != 2 {
		t.Fatalf("view = %+v, want refreshed entry with failures reset", view)
	}
}
