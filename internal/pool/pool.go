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

	// 通道提取模式:每轮先查 /channels,空闲>0 才提取,空了直接跳过
	ChannelMode      bool
	ChannelsFallback int // 通道总数兜底值(/channels 失败时用);0=无兜底
	MaxFetch         int // 单次提取上限(固定模式的每轮数量)
}

// expiredKeep 过期记录在库里保留的时长,超过即物理删除
const expiredKeep = 7 * 24 * time.Hour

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

	// 通道模式状态(供 /stats 展示),每轮 tickFetch 后更新
	chTotal atomic.Int64
	chIdle  atomic.Int64
	chHeld  atomic.Int64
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
	if err := p.tickFetch(ctx); err != nil {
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

// channelFetchOnce 通道提取模式:以 /channels 的空闲数为唯一真源,
// 空闲为 0 时不调提取接口(避免 NO_AVAILABLE_CHANNEL 刷屏)。
func (p *Pool) channelFetchOnce(ctx context.Context) error {
	total, idle, err := p.pc.Channels(ctx)
	if err != nil {
		// 查询失败降级:用已知总数 - 本地未过期数推算缺口
		need := p.fallbackNeed()
		if need <= 0 {
			return nil
		}
		p.log.Warn("查询通道数失败,按本地推算补齐", "err", err, "need", need)
		return p.fetchN(ctx, need)
	}
	p.chTotal.Store(int64(total))

	if idle <= 0 {
		p.refreshChannelStats(total)
		p.log.Debug("通道已满载,本轮跳过提取", "total", total, "held", p.heldCount())
		return nil
	}
	n := idle
	if p.cfg.MaxFetch > 0 && n > p.cfg.MaxFetch {
		n = p.cfg.MaxFetch
	}
	err = p.fetchN(ctx, n)
	p.refreshChannelStats(total) // 提取后反映最新占用
	return err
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

// fallbackNeed /channels 失败时的本地推算:(已知通道总数 - 未过期IP数,含 dead)。
func (p *Pool) fallbackNeed() int {
	total := int(p.chTotal.Load())
	if total == 0 {
		total = p.cfg.ChannelsFallback
	}
	if total == 0 {
		// 完全无信息,保守提一批
		if p.cfg.MaxFetch > 0 {
			return p.cfg.MaxFetch
		}
		return 1
	}
	need := total - p.heldCount()
	if need < 1 {
		return 0
	}
	if p.cfg.MaxFetch > 0 && need > p.cfg.MaxFetch {
		need = p.cfg.MaxFetch
	}
	return need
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
			// 过期记录只标记不删会越积越多:清掉过期超过 7 天的,只留最近一段
			if n, err := p.st.DeleteExpiredBefore(now.Add(-expiredKeep)); err != nil {
				p.log.Warn("数据库清理过期记录失败", "err", err)
			} else if n > 0 {
				p.log.Info("数据库清理过期记录", "db_rows", n, "older_than", expiredKeep)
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
