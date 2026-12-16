package server

import (
	"bufio"
	"encoding/base64"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"https-proxy/internal/pool"
	"https-proxy/internal/provider"
)

// startFakeProxy 启动一个最小可用的 HTTP 正向代理(支持绝对 URI 与 CONNECT),
// 模拟青果上游。user 非空时强制校验 Proxy-Authorization(模拟账密模式)。
func startFakeProxy(t *testing.T, user, pass string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	authOK := func(h http.Header) bool {
		if user == "" {
			return true
		}
		want := "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
		return h.Get("Proxy-Authorization") == want
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				if !authOK(req.Header) {
					_, _ = c.Write([]byte("HTTP/1.1 407 Proxy Authentication Required\r\n\r\n"))
					return
				}
				if req.Method == http.MethodConnect {
					dst, err := net.Dial("tcp", req.URL.Host)
					if err != nil {
						_, _ = c.Write([]byte("HTTP/1.1 502 Bad Gateway\r\n\r\n"))
						return
					}
					defer dst.Close()
					_, _ = c.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))
					done := make(chan struct{}, 2)
					go func() { io.Copy(dst, c); done <- struct{}{} }()
					go func() { io.Copy(c, dst); done <- struct{}{} }()
					<-done
					return
				}
				req.RequestURI = ""
				resp, err := http.DefaultTransport.RoundTrip(req)
				if err != nil {
					_, _ = c.Write([]byte("HTTP/1.1 502 Bad Gateway\r\n\r\n"))
					return
				}
				defer resp.Body.Close()
				_ = resp.Write(c)
			}(c)
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return ln.Addr().String()
}

// startEcho 启动 TCP 回显服务,验证 CONNECT 隧道双向透传。
func startEcho(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() { io.Copy(c, c); c.Close() }()
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return ln.Addr().String()
}

func newTestStack(t *testing.T, upstreamAddr, authUser, authPass string) (gwAddr string) {
	t.Helper()
	log := slog.Default()

	// 假青果 API:返回指向 fake proxy 的代理
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"code":"SUCCESS","data":[{"proxy_ip":"127.0.0.1","server":%q,"area":"测试","isp":"电信","deadline":"%s"}],"request_id":"t"}`,
			upstreamAddr, time.Now().Add(10*time.Minute).In(loc).Format("2006-01-02 15:04:05"))
	}))
	t.Cleanup(api.Close)

	pc := provider.New(api.URL, "test-key", "", 0, 0)
	pl := pool.New(pc, pool.Config{
		MaxIPs:       5,
		ExpireMargin: 5 * time.Second,
	}, log)
	go pl.Run(t.Context())

	ps := NewProxyServer(pl, "127.0.0.1:0", authUser, authPass, log)
	go ps.ListenAndServe(t.Context())

	// 等网关监听;启动时不提取,首个请求进来才会调青果接口
	deadline := time.Now().Add(5 * time.Second)
	for {
		if a := ps.Addr(); a != "" {
			return a
		}
		if time.Now().After(deadline) {
			t.Fatal("gateway not ready in 5s")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// 隧道两个方向长时间没有数据时关闭双方(处理客户端静默断线)。
func TestTunnelIdleTimeout(t *testing.T) {
	ps := NewProxyServer(nil, "127.0.0.1:0", "", "", slog.Default())
	old := tunnelIdleTimeout
	tunnelIdleTimeout = 200 * time.Millisecond
	t.Cleanup(func() { tunnelIdleTimeout = old })

	client, clientSide := net.Pipe()
	upstream, upstreamSide := net.Pipe()
	defer clientSide.Close()
	defer upstreamSide.Close()

	done := make(chan struct{})
	go func() { ps.tunnel(client, upstream); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("idle tunnel was not closed")
	}
	if _, err := clientSide.Write([]byte("x")); err == nil {
		t.Fatal("client side should have been closed")
	}
}

func TestForwardPlainHTTP(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "pong:"+r.URL.Path)
	}))
	defer target.Close()

	gwAddr := newTestStack(t, startFakeProxy(t, "", ""), "", "")

	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{Proxy: func(*http.Request) (*url.URL, error) {
			return url.Parse("http://" + gwAddr)
		}},
	}
	resp, err := client.Get(target.URL + "/ping")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "pong:/ping" {
		t.Fatalf("body = %q", body)
	}
}

func TestConnectTunnel(t *testing.T) {
	echoAddr := startEcho(t)
	gwAddr := newTestStack(t, startFakeProxy(t, "", ""), "", "")

	conn, err := net.DialTimeout("tcp", gwAddr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

	fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", echoAddr, echoAddr)
	br := bufio.NewReader(conn)
	req, _ := http.NewRequest(http.MethodConnect, "http://"+echoAddr, nil)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT status = %d, headers = %v", resp.StatusCode, resp.Header)
	}

	const msg = "hello-tunnel"
	if _, err := conn.Write([]byte(msg)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(br, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != msg {
		t.Fatalf("echo = %q, want %q", buf, msg)
	}
}

// 上游要求账密认证时,网关必须在 CONNECT 与 HTTP 两条路径上都带上 Proxy-Authorization。
func TestUpstreamAuth(t *testing.T) {
	const user, pass = "qg-user", "qg-pass"

	t.Run("CONNECT", func(t *testing.T) {
		echoAddr := startEcho(t)
		gwAddr := newTestStack(t, startFakeProxy(t, user, pass), user, pass)

		conn, err := net.DialTimeout("tcp", gwAddr, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))

		fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", echoAddr, echoAddr)
		br := bufio.NewReader(conn)
		req, _ := http.NewRequest(http.MethodConnect, "http://"+echoAddr, nil)
		resp, err := http.ReadResponse(br, req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("CONNECT status = %d, headers = %v", resp.StatusCode, resp.Header)
		}
		const msg = "auth-tunnel"
		if _, err := conn.Write([]byte(msg)); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, len(msg))
		if _, err := io.ReadFull(br, buf); err != nil {
			t.Fatal(err)
		}
		if string(buf) != msg {
			t.Fatalf("echo = %q, want %q", buf, msg)
		}
	})

	t.Run("HTTP", func(t *testing.T) {
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.WriteString(w, "ok")
		}))
		defer target.Close()

		gwAddr := newTestStack(t, startFakeProxy(t, user, pass), user, pass)
		client := &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{Proxy: func(*http.Request) (*url.URL, error) {
				return url.Parse("http://" + gwAddr)
			}},
		}
		resp, err := client.Get(target.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if string(body) != "ok" {
			t.Fatalf("body = %q", body)
		}
	})
}

// 网关未配置账密但上游要求认证时应失败(验证测试有效性:407 会被当作上游错误)。
func TestUpstreamAuthMissing(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer target.Close()

	gwAddr := newTestStack(t, startFakeProxy(t, "u", "p"), "", "")
	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{Proxy: func(*http.Request) (*url.URL, error) {
			return url.Parse("http://" + gwAddr)
		}},
	}
	resp, err := client.Get(target.URL)
	if err == nil {
		defer resp.Body.Close()
	}
	// 无凭据时上游回 407,网关把它作为上游响应透传(而非报错)
	if err != nil {
		t.Fatalf("expected 407 passthrough, got error: %v", err)
	}
	if resp.StatusCode != http.StatusProxyAuthRequired {
		t.Fatalf("status = %d, want 407", resp.StatusCode)
	}
}
