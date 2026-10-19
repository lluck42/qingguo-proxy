// Package provider 实现青果代理(share.proxy.qg.net)按量提取 API 客户端。
package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"

	// 内嵌 tz 数据库:Windows 上无系统时区库也能解析 Asia/Shanghai
	_ "time/tzdata"

	"https-proxy/internal/model"
)

// 青果返回的 deadline 无时区,为北京时间。
var beijingLoc = func() *time.Location {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		// 理论上不可达:main 已内嵌 time/tzdata
		return time.FixedZone("CST", 8*3600)
	}
	return loc
}()

// 提取配额/API 频率类错误:等待下一分钟重试即可。
const (
	CodeRequestLimit  = "REQUEST_LIMIT_EXCEEDED"
	CodeExtractLimit  = "EXTRACT_LIMIT_EXCEEDED"
	CodeNoResource    = "NO_RESOURCE_FOUND"
	CodeInvalidKey    = "INVALID_KEY"
	CodeUnavailableKey = "UNAVAILABLE_KEY"
	CodeKeyBlock      = "KEY_BLOCK"
)

// APIError 青果接口返回的非 SUCCESS 状态。
type APIError struct {
	Code      string `json:"code"`
	RequestID string `json:"request_id"`
}

func (e *APIError) Error() string {
	return fmt.Sprintf("qgnet api error %s (request_id=%s)", e.Code, e.RequestID)
}

// IsRateLimited 频率/配额受限,退避后可重试。
func IsRateLimited(err error) bool {
	ae, ok := err.(*APIError)
	if !ok {
		return false
	}
	return ae.Code == CodeRequestLimit || ae.Code == CodeExtractLimit
}

// IsFatalAuth key 无效/被封,人工介入才有意义。
func IsFatalAuth(err error) bool {
	ae, ok := err.(*APIError)
	if !ok {
		return false
	}
	switch ae.Code {
	case CodeInvalidKey, CodeUnavailableKey, CodeKeyBlock:
		return true
	}
	return false
}

type qgResponse struct {
	Code      string `json:"code"`
	RequestID string `json:"request_id"`
	Data      []struct {
		ProxyIP  string `json:"proxy_ip"` // 真实出口 IP
		Server   string `json:"server"`   // 代理地址 ip:port
		Area     string `json:"area"`
		ISP      string `json:"isp"`
		Deadline string `json:"deadline"` // 北京时间 YYYY-MM-DD HH:MM:SS
	} `json:"data"`
}

type Client struct {
	apiURL string
	key    string
	num    int
	area   string
	isp    int
	http   *http.Client
}

func New(apiURL, key string, num int, area string, isp int) *Client {
	return &Client{
		apiURL: apiURL,
		key:    key,
		num:    num,
		area:   area,
		isp:    isp,
		http:   &http.Client{Timeout: 10 * time.Second},
	}
}

// Fetch 提取一批代理 IP,deadline 统一转成 UTC。
func (c *Client) Fetch(ctx context.Context) ([]model.ProxyIP, error) {
	q := url.Values{}
	q.Set("key", c.key)
	q.Set("num", fmt.Sprintf("%d", c.num))
	if c.area != "" {
		q.Set("area", c.area)
	}
	if c.isp != 0 {
		q.Set("isp", fmt.Sprintf("%d", c.isp))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.apiURL+"?"+q.Encode(), nil)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("call qgnet: %w", err)
	}
	defer resp.Body.Close()

	var body qgResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("decode qgnet response (http %d): %w", resp.StatusCode, err)
	}
	if body.Code != "SUCCESS" {
		return nil, &APIError{Code: body.Code, RequestID: body.RequestID}
	}

	out := make([]model.ProxyIP, 0, len(body.Data))
	for _, d := range body.Data {
		if d.Server == "" {
			continue
		}
		deadline, err := parseDeadline(d.Deadline)
		if err != nil {
			return nil, fmt.Errorf("parse deadline %q of %s: %w", d.Deadline, d.Server, err)
		}
		out = append(out, model.ProxyIP{
			Server:   d.Server,
			ExitIP:   d.ProxyIP,
			Area:     d.Area,
			ISP:      d.ISP,
			Deadline: deadline,
		})
	}
	return out, nil
}

func parseDeadline(s string) (time.Time, error) {
	return time.ParseInLocation("2006-01-02 15:04:05", s, beijingLoc)
}
