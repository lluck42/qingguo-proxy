package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"https-proxy/internal/pool"
)

// AdminServer 本机管理接口:/stats 池概况,/pool IP 明细。
type AdminServer struct {
	pl  *pool.Pool
	log *slog.Logger
	srv *http.Server
}

func NewAdminServer(pl *pool.Pool, addr string, log *slog.Logger) *AdminServer {
	a := &AdminServer{pl: pl, log: log}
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
	counts := a.pl.CountByStatus(now)
	out := map[string]any{
		"time":          now.Format(time.RFC3339),
		"available_now": a.pl.AvailableCount(), // 可分配给新连接的 IP 数
		"in_flight":     a.pl.InFlightCount(),  // 所有代理上的在途连接总数
		"unexpired":     counts,
	}
	writeJSON(w, out)
}

func (a *AdminServer) handlePool(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, a.pl.ListUnexpired(time.Now()))
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
