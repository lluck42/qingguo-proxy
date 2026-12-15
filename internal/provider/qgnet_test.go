package provider

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestParseDeadlineBeijingToUTC(t *testing.T) {
	got, err := parseDeadline("2023-02-25 15:38:36")
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2023, 2, 25, 7, 38, 36, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("deadline = %v (UTC %v), want %v", got, got.UTC(), want)
	}
}

// tunpool 隧道型资源无 deadline 字段:应按默认有效期入库而不是报错。
func TestFetchEmptyDeadlineUsesDefaultTTL(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{
			"code": "SUCCESS",
			"data": [
				{"proxy_ip": "", "server": "tunpool-abc123.qg.net:25488", "area": "", "isp": "", "deadline": ""}
			],
			"request_id": "rid-2"
		}`))
	}))
	defer srv.Close()

	c := New(srv.URL, "k1", 5, "", 0, false, 3*time.Minute)
	ips, err := c.FetchNum(context.Background(), 0)
	if err != nil {
		t.Fatalf("empty deadline should not fail: %v", err)
	}
	if len(ips) != 1 {
		t.Fatalf("got %d ips, want 1", len(ips))
	}
	if d := ips[0].Deadline; d.Before(time.Now().Add(2*time.Minute)) || d.After(time.Now().Add(4*time.Minute)) {
		t.Fatalf("deadline %v not within default TTL window (now+3min)", d)
	}
}

func TestFetchParsesResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("key") != "k1" || q.Get("num") != "5" {
			t.Errorf("unexpected query: %s", r.URL.RawQuery)
		}
		_, _ = w.Write([]byte(`{
			"code": "SUCCESS",
			"data": [
				{"proxy_ip": "1.2.3.4", "server": "1.2.3.4:59419", "area": "河南省商丘市", "isp": "电信", "deadline": "2026-10-19 12:00:00"},
				{"proxy_ip": "5.6.7.8", "server": "5.6.7.8:20000", "area": "广东省深圳市", "isp": "联通", "deadline": "2026-10-19 12:01:30"}
			],
			"request_id": "rid-1"
		}`))
	}))
	defer srv.Close()

	c := New(srv.URL, "k1", 5, "", 0, false, 0)
	ips, err := c.FetchNum(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(ips) != 2 {
		t.Fatalf("got %d ips, want 2", len(ips))
	}
	first := ips[0]
	if first.Server != "1.2.3.4:59419" || first.ExitIP != "1.2.3.4" || first.Area != "河南省商丘市" || first.ISP != "电信" {
		t.Errorf("unexpected ip: %+v", first)
	}
	wantDeadline := time.Date(2026, 10, 19, 4, 0, 0, 0, time.UTC) // 北京时间 12:00 = UTC 04:00
	if !first.Deadline.Equal(wantDeadline) {
		t.Errorf("deadline = %v, want %v", first.Deadline.UTC(), wantDeadline)
	}
}

// 提取接口配置了 pwd 时必须带上,没配置则只带 key。
func TestPwdParam(t *testing.T) {
	var gotPwd, gotKey []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.URL.Query()["key"]
		gotPwd = r.URL.Query()["pwd"]
		_, _ = w.Write([]byte(`{"code":"SUCCESS","data":[],"request_id":"r"}`))
	}))
	defer srv.Close()

	c := New(srv.URL, "k1", 1, "", 0, false, 0)
	if _, err := c.FetchNum(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if len(gotPwd) != 0 || len(gotKey) != 1 || gotKey[0] != "k1" {
		t.Fatalf("without pwd: key=%v pwd=%v", gotKey, gotPwd)
	}

	c.WithPwd("secret")
	if _, err := c.FetchNum(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if len(gotPwd) != 1 || gotPwd[0] != "secret" {
		t.Fatalf("with pwd: pwd=%v", gotPwd)
	}
}

func TestChannelsAndDistinct(t *testing.T) {
	var gotPaths []string
	var gotDistinct []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPaths = append(gotPaths, r.URL.Path)
		gotDistinct = append(gotDistinct, r.URL.Query().Get("distinct"))
		switch r.URL.Path {
		case "/channels":
			_, _ = w.Write([]byte(`{"code":"SUCCESS","data":{"total":10,"idle":3},"request_id":"r"}`))
		case "/get":
			_, _ = w.Write([]byte(`{"code":"SUCCESS","data":[{"proxy_ip":"1.1.1.1","server":"1.1.1.1:80","area":"","isp":"","deadline":"2026-10-19 12:00:00"}],"request_id":"r"}`))
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer srv.Close()

	c := New(srv.URL+"/get", "k", 5, "", 0, true, 0)

	total, idle, err := c.Channels(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if total != 10 || idle != 3 {
		t.Fatalf("channels = %d/%d, want 10/3", total, idle)
	}

	if _, err := c.FetchNum(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
	if gotPaths[1] != "/get" {
		t.Fatalf("fetch path = %s, want /get", gotPaths[1])
	}
	if gotDistinct[1] != "true" {
		t.Fatalf("distinct = %q, want true (channel mode dedupe)", gotDistinct[1])
	}
}

func TestFetchErrorClassification(t *testing.T) {
	cases := []struct {
		code       string
		rateLimited bool
		fatal      bool
	}{
		{"REQUEST_LIMIT_EXCEEDED", true, false},
		{"EXTRACT_LIMIT_EXCEEDED", true, false},
		{"INVALID_KEY", false, true},
		{"UNAVAILABLE_KEY", false, true},
		{"KEY_BLOCK", false, true},
		{"NO_RESOURCE_FOUND", false, false},
	}
	for _, tc := range cases {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"code": "` + tc.code + `", "request_id": "r"}`))
		}))
		c := New(srv.URL, "k", 1, "", 0, false, 0)
		_, err := c.FetchNum(context.Background(), 0)
		srv.Close()
		if err == nil {
			t.Fatalf("[%s] expected error", tc.code)
		}
		if got := IsRateLimited(err); got != tc.rateLimited {
			t.Errorf("[%s] IsRateLimited = %v, want %v", tc.code, got, tc.rateLimited)
		}
		if got := IsFatalAuth(err); got != tc.fatal {
			t.Errorf("[%s] IsFatalAuth = %v, want %v", tc.code, got, tc.fatal)
		}
	}
}
