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

	c := New(srv.URL, "k1", 5, "", 0)
	ips, err := c.Fetch(context.Background())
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
		c := New(srv.URL, "k", 1, "", 0)
		_, err := c.Fetch(context.Background())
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
