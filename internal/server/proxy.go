// Package server 实现对外服务:标准 HTTP 正向代理(CONNECT 隧道 +
// 普通 HTTP 转发)与本机管理接口。
package server

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"https-proxy/internal/pool"
)

const (
	dialTimeout     = 10 * time.Second
	handshakeReadMS = 15 * time.Second
	// CONNECT 在 Hijack 之后拿不到客户端断开信号,等代理时给一个兜底上限
	acquireConnectTimeout = 60 * time.Second
)

// tunnelIdleTimeout 隧道两个方向都没数据的最长时长,超过即关闭两端:
// 处理客户端静默断线(休眠/掉线)导致的连接泄漏。测试里会调短。
var tunnelIdleTimeout = 5 * time.Minute

// ProxyServer 正向代理。authUser/authPass 非空时,连上游代理使用
// Basic 账密认证(青果"账密模式");留空为白名单模式。
type ProxyServer struct {
	pool      *pool.Pool
	log       *slog.Logger
	transport *http.Transport
	// 每个请求选中的上游:RoundTrip 期间 transport.Proxy 回调按 *http.Request 查这里,
	// 避免多 goroutine 并发改写 transport.Proxy 造成竞争
	proxyFor sync.Map // *http.Request -> string "ip:port"
	srv      *http.Server
	addr     atomic.Value // string,ListenAndServe 成功后可读

	proxyUser string // 上游代理账密认证,空为白名单模式
	proxyPass string

	lastNoUpstream atomic.Int64 // 上次"池空"日志的 unix nano,用于限频(5秒一条)
}

func NewProxyServer(p *pool.Pool, addr, authUser, authPass string, log *slog.Logger) *ProxyServer {
	ps := &ProxyServer{pool: p, log: log, proxyUser: authUser, proxyPass: authPass}
	ps.transport = &http.Transport{
		DialContext:         (&net.Dialer{Timeout: dialTimeout}).DialContext,
		ForceAttemptHTTP2:   false, // 经上游代理走 HTTP/1.1
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 10,
		IdleConnTimeout:     90 * time.Second,
		Proxy: func(r *http.Request) (*url.URL, error) {
			u, ok := ps.proxyFor.Load(r)
			if !ok {
				return nil, nil
			}
			proxyURL := &url.URL{Scheme: "http", Host: u.(string)}
			if authUser != "" {
				proxyURL.User = url.UserPassword(authUser, authPass)
			}
			return proxyURL, nil
		},
	}
	// 不走 ServeMux:新版 mux 会对 CONNECT 请求做路径规范化并回 301 重定向
	ps.srv = &http.Server{
		Addr:              addr,
		Handler:           http.HandlerFunc(ps.handle),
		ReadHeaderTimeout: 30 * time.Second,
	}
	return ps
}

// ListenAndServe 阻塞监听,直到 ctx 取消后优雅关闭。
func (ps *ProxyServer) ListenAndServe(ctx context.Context) error {
	ln, err := net.Listen("tcp", ps.srv.Addr)
	if err != nil {
		return err
	}
	ps.addr.Store(ln.Addr().String())

	errCh := make(chan error, 1)
	go func() {
		if err := ps.srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			errCh <- err
		}
	}()
	ps.log.Info("正向代理已监听", "addr", ln.Addr(), "tip", "客户端设置 HTTPS_PROXY=http://<本机IP>:"+ln.Addr().String())

	select {
	case <-ctx.Done():
		shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return ps.srv.Shutdown(shCtx)
	case err := <-errCh:
		return err
	}
}

// Addr 实际监听地址;未启动前为空。
func (ps *ProxyServer) Addr() string {
	if v, ok := ps.addr.Load().(string); ok {
		return v
	}
	return ""
}

func (ps *ProxyServer) handle(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodConnect {
		ps.handleConnect(w, r)
		return
	}
	ps.handleHTTP(w, r)
}

// upstreamStatusError 上游代理对 CONNECT 返回了非 200(如 407 认证失败)。
type upstreamStatusError struct{ code int }

func (e *upstreamStatusError) Error() string {
	return fmt.Sprintf("upstream CONNECT status %d", e.code)
}

// logAuthHint 上游拒绝认证属于配置问题(账密错误或白名单未加本机IP),与 IP 质量无关。
func (ps *ProxyServer) logAuthHint() {
	ps.log.Error("上游代理拒绝认证(407):检查 provider.auth_user/auth_pass 是否正确,或把本机公网IP加入青果后台白名单")
}

// logNoUpstream 等不到代理(青果提取持续失败且池子全空)时留下线索(限频 5 秒一条)。
func (ps *ProxyServer) logNoUpstream(target string) {
	now := time.Now().UnixNano()
	last := ps.lastNoUpstream.Load()
	if now-last < int64(5*time.Second) {
		return
	}
	if ps.lastNoUpstream.CompareAndSwap(last, now) {
		ps.log.Warn("无可用上游代理,已回503", "target", target,
			"hint", "池子全空且青果提取失败,请检查上方提取失败日志(key/余额/资源)")
	}
}

// handleHTTP 转发普通 http:// 请求(经上游代理以绝对 URI 发出)。
func (ps *ProxyServer) handleHTTP(w http.ResponseWriter, r *http.Request) {
	if !r.URL.IsAbs() {
		http.Error(w, "this is a forward proxy, send absolute URL", http.StatusBadRequest)
		return
	}

	// 所有未过期 IP 一律视为可用:转发失败不换 IP、不重试,直接把失败返回给客户端
	lease, err := ps.pool.Acquire(r.Context())
	if err != nil {
		ps.logNoUpstream(r.Host)
		http.Error(w, "no available upstream proxy", http.StatusServiceUnavailable)
		return
	}
	upstream := lease.Server()

	out := r.Clone(r.Context())
	out.RequestURI = "" // 客户端请求不允许带 RequestURI
	out.Close = false
	// 清理代理链标识头,不给目标站留下"经过代理"的线索
	// (CONNECT 隧道无需处理:TLS 加密,中间层看不到也加不了头)
	out.Header.Del("Proxy-Connection")
	out.Header.Del("Proxy-Authorization") // 客户端发给网关的凭据,不得外传
	out.Header.Del("Via")
	out.Header.Del("X-Forwarded-For")
	out.Header.Del("Forwarded")

	ps.proxyFor.Store(out, upstream)
	resp, err := ps.transport.RoundTrip(out)
	ps.proxyFor.Delete(out)
	if err != nil {
		lease.Release()
		ps.pool.ReportUse(upstream, false)
		ps.log.Debug("HTTP 转发失败", "upstream", upstream, "host", r.Host, "err", err)
		http.Error(w, fmt.Sprintf("upstream proxy failed: %v", err), http.StatusBadGateway)
		return
	}
	if resp.StatusCode == http.StatusProxyAuthRequired {
		// 配置问题不计入 IP 失败,直接透传让客户端立刻感知
		ps.logAuthHint()
		resp.Body.Close()
		lease.Release()
		copyHeader(w.Header(), resp.Header)
		w.WriteHeader(resp.StatusCode)
		return
	}
	ps.pool.ReportUse(upstream, true)

	copyHeader(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)
	// 响应体读完/关闭才归还占用,大文件下载期间仍算在途连接
	body := &releaseBody{ReadCloser: resp.Body, release: lease.Release}
	_, _ = io.Copy(w, body)
	_ = body.Close()
}

// handleConnect 处理 HTTPS CONNECT 隧道:选中上游代理 → 让上游与目标建连 → 双向透传。
func (ps *ProxyServer) handleConnect(w http.ResponseWriter, r *http.Request) {
	host := r.URL.Host
	if host == "" {
		host = r.Host
	}
	if host == "" {
		http.Error(w, "missing host", http.StatusBadRequest)
		return
	}

	client, _, err := w.(http.Hijacker).Hijack()
	if err != nil {
		ps.log.Error("hijack 失败", "err", err)
		return
	}
	defer client.Close()

	// Hijack 之后 r.Context() 不再随客户端断开而取消,单独给个兜底时限
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), acquireConnectTimeout)
	defer cancel()

	// 所有未过期 IP 一律视为可用:建连失败不换 IP、不重试,直接把失败返回给客户端
	lease, err := ps.pool.Acquire(ctx)
	if err != nil {
		ps.logNoUpstream(host)
		respondCONNECT(client, http.StatusServiceUnavailable, "no available upstream proxy")
		return
	}
	upstream := lease.Server()

	upConn, br, err := ps.dialUpstreamCONNECT(upstream, host)
	if err != nil {
		lease.Release()
		var se *upstreamStatusError
		if errors.As(err, &se) && se.code == http.StatusProxyAuthRequired {
			// 配置问题不计入 IP 失败
			ps.logAuthHint()
			respondCONNECT(client, http.StatusProxyAuthRequired, "upstream requires authentication")
			return
		}
		ps.pool.ReportUse(upstream, false)
		ps.log.Debug("CONNECT 建立失败", "upstream", upstream, "host", host, "err", err)
		respondCONNECT(client, http.StatusBadGateway, fmt.Sprintf("upstream proxy failed: %v", err))
		return
	}
	ps.pool.ReportUse(upstream, true)

	// 上游可能已向目标侧预读了数据,先吐给客户端
	if n := br.Buffered(); n > 0 {
		if data, err := io.ReadAll(br); err == nil && len(data) > 0 {
			_, _ = client.Write(data)
		}
	}
	if _, err := client.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n")); err != nil {
		upConn.Close()
		lease.Release()
		return
	}
	ps.tunnel(client, upConn)
	lease.Release()
}

// dialUpstreamCONNECT 连接上游代理并发送 CONNECT,成功返回已建立隧道的目标侧连接。
func (ps *ProxyServer) dialUpstreamCONNECT(upstream, host string) (net.Conn, *bufio.Reader, error) {
	conn, err := net.DialTimeout("tcp", upstream, dialTimeout)
	if err != nil {
		return nil, nil, fmt.Errorf("dial upstream: %w", err)
	}
	_ = conn.SetDeadline(time.Now().Add(handshakeReadMS))

	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Opaque: host},
		Host:   host,
		Header: make(http.Header),
	}
	if ps.proxyUser != "" {
		token := base64.StdEncoding.EncodeToString([]byte(ps.proxyUser + ":" + ps.proxyPass))
		req.Header.Set("Proxy-Authorization", "Basic "+token)
	}
	if err := req.Write(conn); err != nil {
		conn.Close()
		return nil, nil, fmt.Errorf("write CONNECT: %w", err)
	}

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		conn.Close()
		return nil, nil, fmt.Errorf("read CONNECT response: %w", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		conn.Close()
		if resp.StatusCode == http.StatusProxyAuthRequired {
			return nil, nil, &upstreamStatusError{code: resp.StatusCode}
		}
		return nil, nil, fmt.Errorf("upstream CONNECT status %d", resp.StatusCode)
	}
	// 隧道建立,后续为无限时透传
	_ = conn.SetDeadline(time.Time{})
	return conn, br, nil
}

// tunnel 双向透传,任一方向结束即关闭双方;两个方向都超过 tunnelIdleTimeout 没数据也关闭。
func (ps *ProxyServer) tunnel(a, b net.Conn) {
	var lastActivity atomic.Int64
	lastActivity.Store(time.Now().UnixNano())
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(b, &activityReader{r: a, last: &lastActivity}); done <- struct{}{} }()
	go func() { _, _ = io.Copy(a, &activityReader{r: b, last: &lastActivity}); done <- struct{}{} }()

	ticker := time.NewTicker(tunnelIdleTimeout / 4)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			_ = a.Close()
			_ = b.Close()
			return
		case now := <-ticker.C:
			if now.Sub(time.Unix(0, lastActivity.Load())) >= tunnelIdleTimeout {
				// 关闭后两个 io.Copy 都会返回,这里不用等 done
				_ = a.Close()
				_ = b.Close()
				return
			}
		}
	}
}

// activityReader 读到数据即刷新活跃时间(阻塞等待数据时不刷新)。
type activityReader struct {
	r    io.Reader
	last *atomic.Int64
}

func (ar *activityReader) Read(p []byte) (int, error) {
	n, err := ar.r.Read(p)
	if n > 0 {
		ar.last.Store(time.Now().UnixNano())
	}
	return n, err
}

// releaseBody 包装上游响应体:关闭或读完时归还对代理的占用。
type releaseBody struct {
	io.ReadCloser
	release func()
	once    sync.Once
}

func (rb *releaseBody) Close() error {
	rb.once.Do(rb.release)
	return rb.ReadCloser.Close()
}

func respondCONNECT(conn net.Conn, status int, msg string) {
	resp := &http.Response{
		StatusCode: status,
		Status:     fmt.Sprintf("%d %s", status, msg),
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(msg + "\n")),
	}
	_ = resp.Write(conn)
}

func copyHeader(dst, src http.Header) {
	for k, vv := range src {
		for _, v := range vv {
			dst.Add(k, v)
		}
	}
}
