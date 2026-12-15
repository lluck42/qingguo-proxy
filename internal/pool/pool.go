// Package pool 维护内存中的可用代理池:定时同步、有效期淘汰、
// 失败熔断、低水位补拉。纯内存,不落盘:重启后首轮同步即可恢复。
package pool

import (
	"context"
	"log/slog"
	"sync"
	"sort"
	"sync/atomic"
	"time"

	"https-proxy/internal/model"
	"https-proxy/internal/provider"
)

type Config struct {
	FetchInterval time.Duration // 常规提取间隔
	MinAvailable  int           // 可用数低于此值触发补拉
	ExpireMargin  time.Duration // 距 deadline 不足此值不再选用
	FailThreshold int           // 连续失败达阈值剔除

	// 通道提取模式:每轮以 /pool 返回的可用列表为准同步本地池
	ChannelMode      bool
	ChannelsFallback int // 通道总数兜底值(/channels 失败时用);0=无兜底
	MaxFetch         int // 单次提取上限(固定模式的每轮数量)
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
	pc    *provider.Client
	log   *slog.Logger

	mu      sync.RWMutex
	entries map[string]*entry // key: server "ip:port"
	// 稳定顺序的 server 列表:map 遍历顺序随机,轮询必须基于固定顺序才均匀
	order   []string

	rr atomic.Uint64 // 轮询游标

	// 补拉节流:提取频率仍受 FetchInterval 约束,避免打爆每分钟配额
	lastFetch atomic.Int64 // unix nano

	// 通道模式状态(供 /stats 展示),每轮 tickFetch 后更新
	chTotal atomic.Int64
	chIdle  atomic.Int64
	chHeld  atomic.Int64
}

func New(pc *provider.Client, cfg Config, log *slog.Logger) *Pool {
	return &Pool{
		cfg:     cfg,
		pc:      pc,
		log:     log,
		entries: make(map[string]*entry),
	}
}

// Run 阻塞运行所有后台循环,直到 ctx 取消。
func (p *Pool) Run(ctx context.Context) {
	// 启动立即同步一次,尽快填充池子
	p.markFetched()
	if err := p.tickFetch(ctx); err != nil {
		p.log.Error("初始提取失败", "err", err)
	}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); p.fetchLoop(ctx) }()
	go func() { defer wg.Done(); p.sweepLoop(ctx) }()
	go func() { defer wg.Done(); p.lowWaterLoop(ctx) }()
	wg.Wait()
}

func (p *Pool) fetchLoop(ctx context.Context) {
	t := time.NewTicker(p.cfg.FetchInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := p.tickFetch(ctx); err != nil {
				p.log.Warn("定时提取失败", "err", err)
			}
		}
	}
}

// tickFetch 按配置模式分发:通道模式按空闲通道补齐,否则固定节奏提取。
func (p *Pool) tickFetch(ctx context.Context) error {
	if p.cfg.ChannelMode {
		return p.channelFetchOnce(ctx)
	}
	return p.fetchN(ctx, 0)
}

// channelFetchOnce 通道提取模式:/pool 返回的是青果侧维护的"当前可用 IP 列表",
// 每轮直接拿它同步本地池:列表里有的补进来,没有的(已过期/被回收)从本地移除。
// 不再按空闲通道数决定提几个,也就不存在"通道占满时提不到、本地却空着"的问题。
func (p *Pool) channelFetchOnce(ctx context.Context) error {
	// 通道数只用于 /stats 展示,查不到不影响同步
	total := int(p.chTotal.Load())
	if t, _, err := p.pc.Channels(ctx); err == nil {
		total = t
		p.chTotal.Store(int64(t))
	}

	ips, err := p.pc.FetchAvailable(ctx, p.poolListSize(total))
	if err != nil {
		p.logFetchError(ctx, err)
		return err
	}
	added, refreshed, removed := p.replace(ips)
	p.refreshChannelStats(total)
	p.log.Info("同步可用代理完成", "fetched", len(ips), "added", added, "refreshed", refreshed,
		"removed", removed, "available", p.AvailableCount())
	return nil
}

// replace 以青果返回的列表为准同步内存池:返回的合并进来,没返回的移除。
// 已有条目保留本地的成功/失败统计和熔断状态。
func (p *Pool) replace(ips []model.ProxyIP) (added, refreshed, removed int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	added, refreshed = p.mergeLocked(ips)
	in := make(map[string]bool, len(ips))
	for i := range ips {
		in[ips[i].Server] = true
	}
	kept := p.order[:0]
	for _, k := range p.order {
		if in[k] {
			kept = append(kept, k)
			continue
		}
		delete(p.entries, k)
		removed++
	}
	p.order = kept
	return added, refreshed, removed
}

// refreshChannelStats 按本地持有量刷新通道占用展示值(idle = total - held)。
func (p *Pool) refreshChannelStats(total int) {
	held := int64(p.heldCount())
	p.chHeld.Store(held)
	idle := int64(total) - held
	if idle < 0 {
		idle = 0
	}
	p.chIdle.Store(idle)
}

// poolListSize 调 /pool 时请求的条数:目标是把青果侧可用列表一次拿全,
// 所以按通道总数要(即使通道全满);通道数未知时退回单次提取上限。
func (p *Pool) poolListSize(total int) int {
	if total > 0 {
		return total
	}
	if n := int(p.cfg.ChannelsFallback); n > 0 {
		return n
	}
	return p.cfg.MaxFetch
}

// heldCount 本地持有的未过期 IP 数(dead 也占通道,计入)。
func (p *Pool) heldCount() int {
	return len(p.Servers())
}

// ChannelStats 通道模式状态(total/idle/held);非通道模式 ok=false。
func (p *Pool) ChannelStats() (total, idle, held int64, ok bool) {
	if !p.cfg.ChannelMode {
		return 0, 0, 0, false
	}
	return p.chTotal.Load(), p.chIdle.Load(), p.chHeld.Load(), true
}

// fetchN 调用青果 API 提取指定数量(num<=0 用默认)并合并;限频错误退避到下一分钟。
func (p *Pool) fetchN(ctx context.Context, num int) error {
	ips, err := p.pc.FetchNum(ctx, num)
	if err != nil {
		p.logFetchError(ctx, err)
		return err
	}

	added, refreshed := p.merge(ips)
	p.log.Info("提取完成", "fetched", len(ips), "added", added, "refreshed", refreshed,
		"available", p.AvailableCount())
	return nil
}

// logFetchError 提取失败时按错误类型给出处置提示(限频退避、通道占满等待)。
func (p *Pool) logFetchError(ctx context.Context, err error) {
	switch {
	case provider.IsRateLimited(err):
		// 每分钟配额用尽:等到下一分钟边界再继续
		p.log.Warn("提取触发频率/配额限制,退避至下一分钟", "err", err)
		sleepUntilNextMinute(ctx)
	case provider.IsChannelExhausted(err):
		// 通道占满:池内 IP 尚在有效期,等其过期释放通道后自动恢复
		p.log.Info("套餐通道已占满(同时在线IP数达上限),等待已有IP过期释放后自动恢复",
			"available", p.AvailableCount())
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
		}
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
		transition string
	}

	var res *outcome
	p.mu.Lock()
	if e, exists := p.entries[server]; exists {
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
		res = o
	}
	p.mu.Unlock()
	if res == nil {
		return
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
	if err := p.tickFetch(ctx); err != nil {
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

// EntryView /pool 输出的单条记录;统计只覆盖本次运行,重启清零。
type EntryView struct {
	Server       string     `json:"server"`
	ExitIP       string     `json:"exit_ip"`
	Area         string     `json:"area"`
	ISP          string     `json:"isp"`
	Status       string     `json:"status"`
	Deadline     time.Time  `json:"deadline"`
	TTLSeconds   int64      `json:"ttl_seconds"`
	FailCount    int        `json:"fail_count"`
	SuccessCount int64      `json:"success_count"`
	FailTotal    int64      `json:"fail_total"`
	LastCheck    *time.Time `json:"last_check,omitempty"`
	LastUsed     *time.Time `json:"last_used,omitempty"`
}

// ListUnexpired 列出所有未过期代理(含 dead,便于观察质量),按 deadline 先后排序。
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
