// Package pool 维护内存中的可用代理池:定时提取、有效期淘汰、
// 失败熔断、低水位补拉,并周期性把使用统计落库。
package pool

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"https-proxy/internal/model"
	"https-proxy/internal/provider"
	"https-proxy/internal/store"
)

type Config struct {
	FetchInterval time.Duration // 常规提取间隔
	MinAvailable  int           // 可用数低于此值触发补拉
	ExpireMargin  time.Duration // 距 deadline 不足此值不再选用
	FailThreshold int           // 连续失败达阈值剔除
}

type entry struct {
	ip        model.ProxyIP
	failCount int
	success   int64
	fail      int64
	lastUsed  time.Time
	lastCheck time.Time
}

type Pool struct {
	cfg   Config
	st    *store.Store
	pc    *provider.Client
	log   *slog.Logger

	mu      sync.RWMutex
	entries map[string]*entry // key: server "ip:port"
	// 稳定顺序的 server 列表:map 遍历顺序随机,轮询必须基于固定顺序才均匀
	order   []string

	rr atomic.Uint64 // 轮询游标

	// 补拉节流:提取频率仍受 FetchInterval 约束,避免打爆每分钟配额
	lastFetch atomic.Int64 // unix nano
}

func New(st *store.Store, pc *provider.Client, cfg Config, log *slog.Logger) *Pool {
	return &Pool{
		cfg:     cfg,
		st:      st,
		pc:      pc,
		log:     log,
		entries: make(map[string]*entry),
	}
}

// Run 阻塞运行所有后台循环,直到 ctx 取消。
func (p *Pool) Run(ctx context.Context) {
	p.loadFromDB()

	// 启动立即提取一次,尽快填充池子
	p.markFetched()
	if err := p.fetchOnce(ctx); err != nil {
		p.log.Error("初始提取失败", "err", err)
	}

	var wg sync.WaitGroup
	wg.Add(4)
	go func() { defer wg.Done(); p.fetchLoop(ctx) }()
	go func() { defer wg.Done(); p.sweepLoop(ctx) }()
	go func() { defer wg.Done(); p.flushLoop(ctx) }()
	go func() { defer wg.Done(); p.lowWaterLoop(ctx) }()
	wg.Wait()
}

func (p *Pool) loadFromDB() {
	rows, err := p.st.LoadByStatus(model.StatusAvailable)
	if err != nil {
		p.log.Error("从数据库加载可用代理失败", "err", err)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range rows {
		r := rows[i]
		p.entries[r.Server] = &entry{ip: r}
		p.order = append(p.order, r.Server)
	}
	p.log.Info("从数据库恢复代理", "count", len(rows))
}

func (p *Pool) fetchLoop(ctx context.Context) {
	t := time.NewTicker(p.cfg.FetchInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := p.fetchOnce(ctx); err != nil {
				p.log.Warn("定时提取失败", "err", err)
			}
		}
	}
}

// fetchOnce 调用青果 API 并合并结果;限频错误退避到下一分钟。
func (p *Pool) fetchOnce(ctx context.Context) error {
	ips, err := p.pc.Fetch(ctx)
	if err != nil {
		if provider.IsRateLimited(err) {
			// 每分钟配额用尽:等到下一分钟边界再继续
			p.log.Warn("提取触发频率/配额限制,退避至下一分钟", "err", err)
			sleepUntilNextMinute(ctx)
		}
		return err
	}

	added, refreshed, err := p.st.UpsertFresh(ips)
	if err != nil {
		return err
	}
	p.merge(ips)
	p.log.Info("提取完成", "fetched", len(ips), "added", added, "refreshed", refreshed,
		"available", p.AvailableCount())
	return nil
}

// merge 把提取结果合并进内存池(deadline 更新时重置连败)。
func (p *Pool) merge(ips []model.ProxyIP) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range ips {
		in := ips[i]
		// 提取数据不含状态,一律归一化为可用
		in.Status = model.StatusAvailable
		if e, ok := p.entries[in.Server]; ok {
			if in.Deadline.After(e.ip.Deadline) {
				e.ip = in
				e.failCount = 0
			}
			continue
		}
		p.entries[in.Server] = &entry{ip: in}
		p.order = append(p.order, in.Server)
	}
}

func (p *Pool) sweepLoop(ctx context.Context) {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			now := time.Now()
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
			p.mu.Unlock()
			if removed > 0 {
				p.log.Info("清扫过期代理", "mem_removed", removed)
			}
			if n, err := p.st.SweepExpired(now); err != nil {
				p.log.Warn("数据库过期清扫失败", "err", err)
			} else if n > 0 {
				p.log.Info("数据库标记过期", "db_rows", n)
			}
		}
	}
}

func (p *Pool) flushLoop(ctx context.Context) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			p.flushStats()
			return
		case <-t.C:
			p.flushStats()
		}
	}
}

func (p *Pool) flushStats() {
	p.mu.Lock()
	deltas := make([]store.StatDelta, 0, len(p.entries))
	for k, e := range p.entries {
		if e.success == 0 && e.fail == 0 {
			continue
		}
		deltas = append(deltas, store.StatDelta{Server: k, Success: e.success, Fail: e.fail, UsedAt: e.lastUsed})
		e.success, e.fail = 0, 0
	}
	p.mu.Unlock()
	if len(deltas) == 0 {
		return
	}
	if err := p.st.FlushStats(deltas); err != nil {
		p.log.Warn("统计落库失败", "err", err, "n", len(deltas))
	}
}

// Pick 轮询选择一个可用代理,返回 "ip:port";无可用时 ok=false。
func (p *Pool) Pick() (string, bool) {
	expireAt := time.Now().Add(p.cfg.ExpireMargin)
	p.mu.RLock()
	var candidates []string
	for _, k := range p.order {
		if e, ok := p.entries[k]; ok && e.ip.Status == model.StatusAvailable && e.ip.Deadline.After(expireAt) {
			candidates = append(candidates, k)
		}
	}
	p.mu.RUnlock()
	if len(candidates) == 0 {
		return "", false
	}
	idx := p.rr.Add(1) - 1
	return candidates[int(idx%uint64(len(candidates)))], true
}

// ReportUse 上报一次实际转发结果:成功清零连败,失败累计并可能触发熔断。
func (p *Pool) ReportUse(server string, ok bool) { p.report(server, ok, false) }

// ReportCheck 上报一次主动拨测结果。
func (p *Pool) ReportCheck(server string, ok bool) { p.report(server, ok, true) }

func (p *Pool) report(server string, ok bool, fromChecker bool) {
	type outcome struct {
		failCount  int
		status     string
		changed    bool
		transition string
	}

	var res *outcome
	p.mu.Lock()
	if e, exists := p.entries[server]; exists {
		prevFail, prevStatus := e.failCount, e.ip.Status
		o := &outcome{}
		if fromChecker {
			e.lastCheck = time.Now()
		} else {
			e.lastUsed = time.Now()
		}
		if ok {
			e.success++
			if e.failCount > 0 || e.ip.Status == model.StatusDead {
				e.failCount = 0
				if e.ip.Status == model.StatusDead {
					e.ip.Status = model.StatusAvailable
					o.transition = model.StatusAvailable
				}
			}
		} else {
			e.fail++
			e.failCount++
			if e.failCount >= p.cfg.FailThreshold && e.ip.Status != model.StatusDead {
				e.ip.Status = model.StatusDead
				o.transition = model.StatusDead
			}
		}
		o.failCount = e.failCount
		o.status = e.ip.Status
		o.changed = e.failCount != prevFail || e.ip.Status != prevStatus
		res = o
	}
	p.mu.Unlock()
	if res == nil {
		return
	}

	// 连败计数/状态变化落库;拨测额外更新 last_check(统计量走周期 flush)
	if res.changed || fromChecker {
		if err := p.st.PersistResult(server, res.failCount, res.status, fromChecker); err != nil {
			p.log.Warn("结果落库失败", "server", server, "err", err)
		}
	}
	if res.transition == model.StatusDead {
		p.log.Warn("代理连续失败已剔除", "server", server, "threshold", p.cfg.FailThreshold)
	} else if res.transition == model.StatusAvailable {
		p.log.Info("代理恢复可用", "server", server)
	}
}

// AvailableCount 当前可被 Pick 选中的代理数。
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

// lowWaterLoop 定期检查可用水位,不足时节流补拉。
func (p *Pool) lowWaterLoop(ctx context.Context) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			p.FetchNowIfLow(ctx)
		}
	}
}

// FetchNowIfLow 低水位补拉:可用数不足且距上次提取超过间隔时立即提取。
func (p *Pool) FetchNowIfLow(ctx context.Context) {
	if p.AvailableCount() >= p.cfg.MinAvailable {
		return
	}
	if !p.tryAcquireFetchSlot() {
		return
	}
	p.log.Info("可用代理低于水位线,触发补拉", "available", p.AvailableCount())
	if err := p.fetchOnce(ctx); err != nil {
		p.log.Warn("补拉失败", "err", err)
	}
}

func (p *Pool) tryAcquireFetchSlot() bool {
	now := time.Now().UnixNano()
	last := p.lastFetch.Load()
	if now-last < int64(p.cfg.FetchInterval) {
		return false
	}
	return p.lastFetch.CompareAndSwap(last, now)
}

func (p *Pool) markFetched() { p.lastFetch.Store(time.Now().UnixNano()) }

func sleepUntilNextMinute(ctx context.Context) {
	now := time.Now()
	next := now.Truncate(time.Minute).Add(time.Minute)
	d := next.Sub(now)
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
