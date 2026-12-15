// Package store 封装 GORM/SQLite 持久化操作。
package store

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"https-proxy/internal/model"
)

type Store struct {
	db *gorm.DB
}

// StatDelta 一次 flush 周期内某个代理的使用统计增量。
type StatDelta struct {
	Server  string
	Success int64
	Fail    int64
	UsedAt  time.Time
}

// Open 打开(必要时创建)SQLite 库并迁移表结构。
func Open(path string) (*Store, error) {
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create db dir: %w", err)
		}
	}
	// busy_timeout 缓解并发写锁冲突,WAL 提升读写并行度
	dsn := path + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{
		Logger: logger.Discard,
	})
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	if err := db.AutoMigrate(&model.ProxyIP{}); err != nil {
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	sqlDB, err := s.db.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}

// UpsertFresh 写入一批新提取的代理:新地址插入并置为 available;
// 已存在的地址仅当新 deadline 更晚时刷新信息(避免旧数据覆盖新的有效期)。
func (s *Store) UpsertFresh(ips []model.ProxyIP) (added, refreshed int, err error) {
	if len(ips) == 0 {
		return 0, 0, nil
	}
	err = s.db.Transaction(func(tx *gorm.DB) error {
		for i := range ips {
			incoming := ips[i]
			var existing model.ProxyIP
			res := tx.Where("server = ?", incoming.Server).Limit(1).Find(&existing)
			if res.Error != nil {
				return res.Error
			}
			if existing.ID == 0 {
				incoming.Status = model.StatusAvailable
				if err := tx.Create(&incoming).Error; err != nil {
					return err
				}
				added++
				continue
			}
			if !incoming.Deadline.After(existing.Deadline) {
				continue
			}
			// deadline 变长了说明代理商续期/重新分配,恢复为可用
			if err := tx.Model(&existing).Updates(map[string]any{
				"exit_ip":    incoming.ExitIP,
				"area":       incoming.Area,
				"isp":        incoming.ISP,
				"deadline":   incoming.Deadline,
				"status":     model.StatusAvailable,
				"fail_count": 0,
			}).Error; err != nil {
				return err
			}
			refreshed++
		}
		return nil
	})
	return added, refreshed, err
}

// SweepExpired 把超过 deadline 的代理标记为 expired,返回受影响行数。
func (s *Store) SweepExpired(now time.Time) (int64, error) {
	res := s.db.Model(&model.ProxyIP{}).
		Where("status <> ? AND deadline < ?", model.StatusExpired, now).
		Update("status", model.StatusExpired)
	return res.RowsAffected, res.Error
}

// DeleteExpiredBefore 物理删除 deadline 早于 cutoff 的记录,返回删除行数。
// 过期记录只标记不删会越积越多,定期清理把库大小控制在最近一段时间的量级。
func (s *Store) DeleteExpiredBefore(cutoff time.Time) (int64, error) {
	res := s.db.Where("deadline < ?", cutoff).Delete(&model.ProxyIP{})
	return res.RowsAffected, res.Error
}

// LoadByStatus 读取指定状态的代理(内存池启动加载用)。
func (s *Store) LoadByStatus(status string) ([]model.ProxyIP, error) {
	var out []model.ProxyIP
	err := s.db.Where("status = ?", status).Find(&out).Error
	return out, err
}

// PersistResult 落库一次使用/拨测结果;failCount 与 status 由内存池裁决。
// updateLastCheck 为 true 时同步刷新 last_check(拨测场景)。
func (s *Store) PersistResult(server string, failCount int, status string, updateLastCheck bool) error {
	updates := map[string]any{
		"fail_count": failCount,
		"status":     status,
	}
	if updateLastCheck {
		updates["last_check"] = time.Now()
	}
	return s.db.Model(&model.ProxyIP{}).Where("server = ?", server).Updates(updates).Error
}

// FlushStats 把内存累计的使用统计批量写库。
func (s *Store) FlushStats(deltas []StatDelta) error {
	if len(deltas) == 0 {
		return nil
	}
	return s.db.Transaction(func(tx *gorm.DB) error {
		for _, d := range deltas {
			res := tx.Model(&model.ProxyIP{}).
				Where("server = ?", d.Server).
				Updates(map[string]any{
					"success_count": gorm.Expr("success_count + ?", d.Success),
					"fail_total":    gorm.Expr("fail_total + ?", d.Fail),
					"last_used":     d.UsedAt,
				})
			if res.Error != nil {
				return res.Error
			}
		}
		return nil
	})
}

// PoolView /stats /pool 输出的单条记录。
type PoolView struct {
	Server       string    `json:"server"`
	ExitIP       string    `json:"exit_ip"`
	Area         string    `json:"area"`
	ISP          string    `json:"isp"`
	Status       string    `json:"status"`
	Deadline     time.Time `json:"deadline"`
	TTLSeconds   int64     `json:"ttl_seconds"`
	FailCount    int       `json:"fail_count"`
	SuccessCount int64     `json:"success_count"`
	FailTotal    int64     `json:"fail_total"`
	LastCheck    *time.Time `json:"last_check,omitempty"`
	LastUsed     *time.Time `json:"last_used,omitempty"`
}

// ListUnexpired 列出所有未过期代理(含 dead,便于观察质量)。
func (s *Store) ListUnexpired(now time.Time) ([]PoolView, error) {
	var rows []model.ProxyIP
	if err := s.db.Where("deadline > ?", now).Order("deadline").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]PoolView, 0, len(rows))
	for _, r := range rows {
		out = append(out, PoolView{
			Server:       r.Server,
			ExitIP:       r.ExitIP,
			Area:         r.Area,
			ISP:          r.ISP,
			Status:       r.Status,
			Deadline:     r.Deadline,
			TTLSeconds:   int64(r.TTL(now).Seconds()),
			FailCount:    r.FailCount,
			SuccessCount: r.SuccessCount,
			FailTotal:    r.FailTotal,
			LastCheck:    r.LastCheck,
			LastUsed:     r.LastUsed,
		})
	}
	return out, nil
}

// CountByStatus 各状态数量。
func (s *Store) CountByStatus(now time.Time) (map[string]int64, error) {
	var rows []struct {
		Status string
		N      int64
	}
	err := s.db.Model(&model.ProxyIP{}).
		Select("status, count(*) as n").
		Where("deadline > ?", now).
		Group("status").
		Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(rows))
	for _, r := range rows {
		out[r.Status] = r.N
	}
	return out, nil
}
