package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"https-proxy/internal/pool"
	"https-proxy/internal/store"
)

// AdminServer 本机管理接口:/stats 池概况,/pool IP 明细。
type AdminServer struct {
	st   *store.Store
	pl   *pool.Pool
	log  *slog.Logger
	srv  *http.Server
}

func NewAdminServer(st *store.Store, pl *pool.Pool, addr string, log *slog.Logger) *AdminServer {
	a := &AdminServer{st: st, pl: pl, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("/stats", a.handleStats)
	mux.HandleFunc("/pool", a.handlePool)
	a.srv = &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	return a
}

// ListenAndServe 阻塞监听,直到 ctx 取消后关闭。
func (a *AdminServer) ListenAndServe(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		if err := a.srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()
	a.log.Info("管理接口已监听", "addr", a.srv.Addr)

	select {
	case <-ctx.Done():
		return a.srv.Close()
	case err := <-errCh:
		return err
	}
}

func (a *AdminServer) handleStats(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	counts, err := a.st.CountByStatus(now)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	out := map[string]any{
		"time":          now.Format(time.RFC3339),
		"available_now": a.pl.AvailableCount(),
		"unexpired":     counts,
	}
	// 通道提取模式:附带通道利用率(占用=total-idle)
	if total, idle, held, ok := a.pl.ChannelStats(); ok {
		out["channels"] = map[string]int64{
			"total":    total,
			"idle":     idle,
			"occupied": total - idle,
			"pool_held": held,
		}
	}
	writeJSON(w, out)
}

func (a *AdminServer) handlePool(w http.ResponseWriter, r *http.Request) {
	rows, err := a.st.ListUnexpired(time.Now())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, rows)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
