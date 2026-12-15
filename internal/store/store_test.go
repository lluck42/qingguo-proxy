package store

import (
	"path/filepath"
	"testing"
	"time"

	"https-proxy/internal/model"
)

// 只删过期超过保留期的记录;未过期的和刚过期的都要留下。
func TestDeleteExpiredBefore(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Now()
	ips := []model.ProxyIP{
		{Server: "alive:1", ExitIP: "1.1.1.1", Status: model.StatusAvailable, Deadline: now.Add(time.Hour)},
		{Server: "recent:1", ExitIP: "1.1.1.2", Status: model.StatusExpired, Deadline: now.Add(-24 * time.Hour)},
		{Server: "old:1", ExitIP: "1.1.1.3", Status: model.StatusExpired, Deadline: now.Add(-8 * 24 * time.Hour)},
	}
	// 绕过 UpsertFresh:它会把关库的记录重置为 available,这里要保留 expired 状态
	for _, ip := range ips {
		if err := st.db.Create(&ip).Error; err != nil {
			t.Fatal(err)
		}
	}

	n, err := st.DeleteExpiredBefore(now.Add(-7 * 24 * time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("deleted %d rows, want 1", n)
	}
	rows, err := st.LoadByStatus(model.StatusExpired)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Server != "recent:1" {
		t.Fatalf("remaining expired rows = %+v, want only recent:1", rows)
	}
}
