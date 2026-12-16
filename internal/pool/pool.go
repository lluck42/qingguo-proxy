// Package pool 维护内存中的代理池:有请求时按需提取、连接分给最闲的 IP、到期淘汰。
// 没有流量时不提取,池子随 IP 到期自然清空;纯内存,不落盘。
package pool

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"https-proxy/internal/model"
	"https-proxy/internal/provider"
)

type Config struct {
	ExpireMargin time.Duration // 距 deadline 不足此值不再分配给新连接
	MaxIPs       int           // 同时持有的代理 IP 上限(有请求时一次提取补满到这里)
}

// 节流时间,写死在代码里不进配置文件。
const (
	fetchMinGap      = time.Second     // 两次提取的最小间隔(/get 限频 60 次/分钟)
	fetchFailBackoff = 5 * time.Second // 提取失败后的重试间隔;限频错误退避到下一分钟
	fetchTimeout     = 15 * time.Second
	sweepInterval    = 10 * time.Second
)

type entry struct {
	ip        model.ProxyIP
	failCount int
	success   int64
	fail      int64
	lastUsed  time.Time
	lastCheck time.Time

	inFlight atomic.Int64 // 该 IP 上在途的连接数
}

type Pool struct {
	cfg Config
	pc  *provider.Client
	log *slog.Logger

	mu      sync.RWMutex
	entries map[string]*entry // key: server "ip:port"
	// 稳定顺序的 server 列表:map 遍历顺序随机,挑选必须基于固定顺序才稳定
	order []string

	rr atomic.Uint64 // 在途数并列时的轮询游标

	// fetchDone 非 nil 表示有一次提取在进行,等待者等它关闭
	fetchDone   chan struct{}
	nextFetchAt time.Time     // 最早可再次提取的时间(成功后 1s,失败后退避)
	changed     chan struct{} // 池子变化广播通道,每次变化后更换
}

func New(pc *provider.Client, cfg Config, log *slog.Logger) *Pool {
	return &Pool{
		cfg:     cfg,
		pc:      pc,
		log:     log,
		entries: make(map[string]*entry),
		changed: make(chan struct{}),
	}
}

// Run 阻塞运行后台循环,直到 ctx 取消。启动时不提取:有请求进来才按需提取。
func (p *Pool) Run(ctx context.Context) {
	p.sweepLoop(ctx)
}

// Lease 一次连接对代理的占用;连接结束后必须调用 Release。
type Lease struct {
	e    *entry
	once sync.Once
}

// Server 被分配的代理地址 "ip:port"。
func (l *Lease) Server() string { return l.e.ip.Server }

// Release 归还在途计数;可重复调用,只有第一次生效。
func (l *Lease) Release() {
	l.once.Do(func() { l.e.inFlight.Add(-1) })
}

// Acquire 为一条连接分配代理:分给在途连接最少的可用 IP;没有可用 IP 时触发提取并等待。
// 只有池子全空且提取持续失败时才会一直等待,直到 ctx 结束。
func (p *Pool) Acquire(ctx context.Context) (*Lease, error) {
	for {
		p.mu.Lock()
		now := time.Now()
		if l := p.acquireLocked(now); l != nil {
			p.mu.Unlock()
			return l, nil
		}

		// 没有可用 IP:等正在进行的提取,或按节流等待/发起下一次提取
		changed := p.changed
		var done <-chan struct{}
		var after <-chan time.Time
		if p.fetchDone != nil {
			done = p.fetchDone
		} else if wait := p.nextFetchAt.Sub(now); wait > 0 {
			t := time.NewTimer(wait)
			defer t.Stop()
			after = t.C
		} else {
			p.fetchDone = make(chan struct{})
			done = p.fetchDone
			go p.fetchOne()
		}
		p.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		case <-done:
		case <-after:
		}
	}
}

// acquireLocked 选在途连接最少的可用 IP(并列按固定顺序轮询);没有返回 nil(需要提取)。
func (p *Pool) acquireLocked(now time.Time) *Lease {
	best := p.leastBusyLocked(now.Add(p.cfg.ExpireMargin))
	if best == nil {
		// 连"未临近过期"的都没有时,临近过期的也先顶上,总比让请求等着强
		best = p.leastBusyLocked(now)
	}
	if best == nil {
		return nil
	}
	best.inFlight.Add(1)
	return &Lease{e: best}
}

func (p *Pool) leastBusyLocked(usableAt time.Time) *entry {
	var best *entry
	var least int64
	tie := 0 // 与 best 在途数并列的条目个数(含 best)
	for _, k := range p.order {
		e, ok := p.entries[k]
		if !ok || e.ip.Status != model.StatusAvailable || !e.ip.Deadline.After(usableAt) {
			continue
		}
		n := e.inFlight.Load()
		switch {
		case best == nil || n < least:
			best, least, tie = e, n, 1
		case n == least:
			// 并列最闲的几个轮询(蓄水池抽样),保证连接摊得均匀
			tie++
			if p.rr.Add(1)%uint64(tie) == 0 {
				best = e
			}
		}
	}
	return best
}

// fetchOne 把池子补满到 MaxIPs,完成后唤醒所有等待的请求。
// 提取用自己的 ctx:发起请求的客户端中途断开,不影响其他等待者拿到结果。
func (p *Pool) fetchOne() {
	p.mu.RLock()
	want := p.cfg.MaxIPs - len(p.order)
	p.mu.RUnlock()
	if want <= 0 {
		want = 1
	}

	ctx, cancel := context.WithTimeout(context.Background(), fetchTimeout)
	defer cancel()
	ips, err := p.pc.FetchNum(ctx, want)

	now := time.Now()
	added, held := 0, 0
	p.mu.Lock()
	switch {
	case err != nil:
		p.nextFetchAt = now.Add(fetchFailBackoff)
		if provider.IsRateLimited(err) {
			p.nextFetchAt = now.Truncate(time.Minute).Add(time.Minute)
			if d := p.nextFetchAt.Sub(now); d < fetchFailBackoff {
				p.nextFetchAt = now.Add(fetchFailBackoff)
			}
		}
	case len(ips) == 0:
		// 接口成功但没给 IP:按失败处理,退避后再试
		p.nextFetchAt = now.Add(fetchFailBackoff)
	default:
		p.nextFetchAt = now.Add(fetchMinGap)
		added, _ = p.mergeLocked(ips)
	}
	held = len(p.order)
	close(p.fetchDone)
	p.fetchDone = nil
	p.broadcastLocked()
	p.mu.Unlock()

	switch {
	case err != nil:
		if provider.IsFatalAuth(err) {
			p.log.Error("提取失败:青果 key 异常,需人工处理", "err", err)
		} else {
			p.log.Warn("提取失败", "want", want, "err", err)
		}
	case added == 0:
		p.log.Warn("提取未返回新的代理", "want", want, "fetched", len(ips))
	default:
		p.log.Info("提取完成", "want", want, "added", added, "held", held)
	}
}

func (p *Pool) broadcastLocked() {
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *Pool) sweepLoop(ctx context.Context) {
	t := time.NewTicker(sweepInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			p.sweep(time.Now())
		}
	}
}

// sweep 清除过期 IP。清除后不补:没流量就不提取,有请求进来发现没有可用 IP 才提取。
func (p *Pool) sweep(now time.Time) {
	p.mu.Lock()
	kept := p.order[:0]
	removed := 0
	for _, k := range p.order {
		if e, ok := p.entries[k]; ok && e.ip.Deadline.After(now) {
			kept = append(kept, k)
		} else {
			delete(p.entries, k)
			removed++
		}
	}
	p.order = kept
	held := len(kept)
	p.mu.Unlock()

	if removed > 0 {
		p.log.Info("清扫过期代理", "mem_removed", removed, "held", held)
	}
}

// merge 把提取结果合并进内存池(deadline 更新时重置连败),返回新增/刷新的条数。
func (p *Pool) merge(ips []model.ProxyIP) (added, refreshed int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.mergeLocked(ips)
}

func (p *Pool) mergeLocked(ips []model.ProxyIP) (added, refreshed int) {
	for i := range ips {
		in := ips[i]
		// 提取数据不含状态,一律归一化为可用
		in.Status = model.StatusAvailable
		if e, ok := p.entries[in.Server]; ok {
			if in.Deadline.After(e.ip.Deadline) {
				e.ip = in
				e.failCount = 0
				refreshed++
			}
			continue
		}
		p.entries[in.Server] = &entry{ip: in}
		p.order = append(p.order, in.Server)
		added++
	}
	return added, refreshed
}

// ReportUse 上报一次实际转发结果:成功清零连败,失败累计并可能触发熔断。
func (p *Pool) ReportUse(server string, ok bool) { p.report(server, ok, false) }

// ReportCheck 上报一次主动拨测结果。
func (p *Pool) ReportCheck(server string, ok bool) { p.report(server, ok, true) }

// report 只记录成功/失败次数供 /pool 展示。不做熔断:青果返回且未过期的 IP 一律视为可用,
// 不因失败次数在本地剔除。
func (p *Pool) report(server string, ok bool, fromChecker bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	e, exists := p.entries[server]
	if !exists {
		return
	}
	if fromChecker {
		e.lastCheck = time.Now()
	} else {
		e.lastUsed = time.Now()
	}
	if ok {
		e.success++
		e.failCount = 0
	} else {
		e.fail++
		e.failCount++
	}
}

// AvailableCount 当前可分配给新连接的代理数(未临近过期)。
func (p *Pool) AvailableCount() int {
	now := time.Now()
	p.mu.RLock()
	defer p.mu.RUnlock()
	n := 0
	for _, e := range p.entries {
		if e.ip.Status == model.StatusAvailable && e.ip.Deadline.After(now.Add(p.cfg.ExpireMargin)) {
			n++
		}
	}
	return n
}

// InFlightCount 所有代理上的在途连接总数。
func (p *Pool) InFlightCount() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var n int64
	for _, e := range p.entries {
		n += e.inFlight.Load()
	}
	return n
}

// Servers 返回内存中所有未过期代理的地址(拨测遍历用)。
func (p *Pool) Servers() []string {
	now := time.Now()
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]string, 0, len(p.entries))
	for _, k := range p.order {
		if e, ok := p.entries[k]; ok && e.ip.Deadline.After(now) {
			out = append(out, k)
		}
	}
	return out
}

// EntryView /pool 输出的单条记录;统计只覆盖本次运行,重启清零。
type EntryView struct {
	Server       string     `json:"server"`
	ExitIP       string     `json:"exit_ip"`
	Area         string     `json:"area"`
	ISP          string     `json:"isp"`
	Status       string     `json:"status"`
	Deadline     time.Time  `json:"deadline"`
	TTLSeconds   int64      `json:"ttl_seconds"`
	InFlight     int64      `json:"in_flight"` // 该 IP 上在途连接数
	FailCount    int        `json:"fail_count"`
	SuccessCount int64      `json:"success_count"`
	FailTotal    int64      `json:"fail_total"`
	LastCheck    *time.Time `json:"last_check,omitempty"`
	LastUsed     *time.Time `json:"last_used,omitempty"`
}

// ListUnexpired 列出所有未过期代理,按 deadline 先后排序。
func (p *Pool) ListUnexpired(now time.Time) []EntryView {
	p.mu.RLock()
	keys := make([]string, 0, len(p.order))
	for _, k := range p.order {
		if e, ok := p.entries[k]; ok && e.ip.Deadline.After(now) {
			keys = append(keys, k)
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		return p.entries[keys[i]].ip.Deadline.Before(p.entries[keys[j]].ip.Deadline)
	})
	out := make([]EntryView, 0, len(keys))
	for _, k := range keys {
		e := p.entries[k]
		out = append(out, EntryView{
			Server:       e.ip.Server,
			ExitIP:       e.ip.ExitIP,
			Area:         e.ip.Area,
			ISP:          e.ip.ISP,
			Status:       e.ip.Status,
			Deadline:     e.ip.Deadline,
			TTLSeconds:   int64(e.ip.Deadline.Sub(now).Seconds()),
			InFlight:     e.inFlight.Load(),
			FailCount:    e.failCount,
			SuccessCount: e.success,
			FailTotal:    e.fail,
			LastCheck:    timePtr(e.lastCheck),
			LastUsed:     timePtr(e.lastUsed),
		})
	}
	p.mu.RUnlock()
	return out
}

// CountByStatus 未过期代理按状态计数。
func (p *Pool) CountByStatus(now time.Time) map[string]int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := map[string]int64{}
	for _, e := range p.entries {
		if e.ip.Deadline.After(now) {
			out[e.ip.Status]++
		}
	}
	return out
}

func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}
