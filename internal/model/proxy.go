// Package model 定义持久化到 SQLite 的数据模型。
package model

import "time"

// IP 状态机:available(可用) -> dead(拨测连续失败被剔除) / expired(超过 deadline)
const (
	StatusAvailable = "available"
	StatusDead      = "dead"
	StatusExpired   = "expired"
)

// ProxyIP 池中一个上游代理。Server 为青果返回的代理地址 ip:port,是唯一标识。
type ProxyIP struct {
	ID uint `gorm:"primaryKey"`
	// 代理地址 ip:port,去重键
	Server string `gorm:"uniqueIndex;size:64"`
	// 真实出口 IP(青果 proxy_ip 字段)
	ExitIP string `gorm:"size:64"`
	Area   string `gorm:"size:64"`
	ISP    string `gorm:"size:16"`
	// 失效时间(UTC)
	Deadline time.Time
	Status   string `gorm:"size:16;index"`
	// 连续失败次数,成功清零
	FailCount int
	// 累计使用统计
	SuccessCount int64
	FailTotal    int64
	LastCheck    *time.Time
	LastUsed     *time.Time
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// 剩余有效期;<=0 表示已过期。
func (p *ProxyIP) TTL(now time.Time) time.Duration {
	return p.Deadline.Sub(now)
}
