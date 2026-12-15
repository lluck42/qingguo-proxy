// Package model 定义代理池的数据模型(纯内存,不落盘)。
package model

import "time"

// IP 状态:available(可用) / dead(连续失败被剔除)
const (
	StatusAvailable = "available"
	StatusDead      = "dead"
)

// ProxyIP 池中一个上游代理。Server 为青果返回的代理地址 ip:port,是唯一标识。
type ProxyIP struct {
	// 代理地址 ip:port,去重键
	Server string
	// 真实出口 IP(青果 proxy_ip 字段)
	ExitIP string
	Area   string
	ISP    string
	// 失效时间(UTC)
	Deadline time.Time
	Status   string
}
