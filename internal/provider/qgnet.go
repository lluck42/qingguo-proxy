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
	CodeRequestLimit   = "REQUEST_LIMIT_EXCEEDED"
	CodeExtractLimit   = "EXTRACT_LIMIT_EXCEEDED"
	CodeNoResource     = "NO_RESOURCE_FOUND"
	CodeInvalidKey     = "INVALID_KEY"
	CodeUnavailableKey = "UNAVAILABLE_KEY"
	CodeKeyBlock       = "KEY_BLOCK"
	CodeNoChannel      = "NO_AVAILABLE_CHANNEL"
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

// IsChannelExhausted 通道提取套餐的在线 IP 数达到上限,
// 等已有 IP 过期释放通道后自动恢复,无需人工干预。
func IsChannelExhausted(err error) bool {
	ae, ok := err.(*APIError)
	return ok && ae.Code == CodeNoChannel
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
	apiURL     string
	key        string
	num        int
	area       string
	isp        int
	distinct   bool          // true: 不提取已在用的 IP(通道模式填充空闲通道用)
	defaultTTL time.Duration // 资源无 deadline 字段时(如 tunpool 隧道型)的假定有效期
	http       *http.Client

	pwd string // 提取接口的 pwd 参数(青果 Authpwd);空则不带
}

// WithPwd 设置提取接口的 pwd 参数,不设则请求只带 key。
func (c *Client) WithPwd(pwd string) *Client {
	c.pwd = pwd
	return c
}

// authQuery 提取/查通道接口的公共鉴权参数:key 必带,pwd 配置了才带。
func (c *Client) authQuery() url.Values {
	q := url.Values{"key": {c.key}}
	if c.pwd != "" {
		q.Set("pwd", c.pwd)
	}
	return q
}

func New(apiURL, key string, num int, area string, isp int, distinct bool, defaultTTL time.Duration) *Client {
	if defaultTTL <= 0 {
		defaultTTL = 5 * time.Minute
	}
	return &Client{
		apiURL:     apiURL,
		key:        key,
		num:        num,
		area:       area,
		isp:        isp,
		distinct:   distinct,
		defaultTTL: defaultTTL,
		http:       &http.Client{Timeout: 10 * time.Second},
	}
}

// channelsURL 由提取接口地址推导:/get → /channels(同域名)
func (c *Client) channelsURL() string {
	u, err := url.Parse(c.apiURL)
	if err != nil {
		return ""
	}
	u.Path = "/channels"
	return u.String()
}

type channelsResponse struct {
	Code      string `json:"code"`
	RequestID string `json:"request_id"`
	Data      struct {
		Total int `json:"total"`
		Idle  int `json:"idle"`
	} `json:"data"`
}

// Channels 查询通道提取套餐的通道总数与空闲数。
func (c *Client) Channels(ctx context.Context) (total, idle int, err error) {
	u := c.channelsURL()
	if u == "" {
		return 0, 0, fmt.Errorf("invalid api_url, cannot derive /channels")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u+"?"+c.authQuery().Encode(), nil)
	if err != nil {
		return 0, 0, fmt.Errorf("build request: %w", err)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, 0, fmt.Errorf("call /channels: %w", err)
	}
	defer resp.Body.Close()

	var body channelsResponse
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return 0, 0, fmt.Errorf("decode /channels response (http %d): %w", resp.StatusCode, err)
	}
	if body.Code != "SUCCESS" {
		return 0, 0, &APIError{Code: body.Code, RequestID: body.RequestID}
	}
	return body.Data.Total, body.Data.Idle, nil
}

// Fetch 提取一批代理 IP,deadline 统一转成 UTC。
// num<=0 时使用构造时的默认值。
func (c *Client) FetchNum(ctx context.Context, num int) ([]model.ProxyIP, error) {
	if num <= 0 {
		num = c.num
	}
	q := c.authQuery()
	q.Set("num", fmt.Sprintf("%d", num))
	if c.distinct {
		q.Set("distinct", "true")
	}
	c.setFilters(q)
	return c.get(ctx, q)
}

// FetchAvailable 调 /pool 取青果侧维护的"当前可用 IP 列表":同样支持 num 与地区筛选,
// 已提取的 IP 在生命周期内可重复返回,不额外占通道。num<=0 用构造时的默认值。
func (c *Client) FetchAvailable(ctx context.Context, num int) ([]model.ProxyIP, error) {
	if num <= 0 {
		num = c.num
	}
	q := c.authQuery()
	q.Set("num", fmt.Sprintf("%d", num))
	c.setFilters(q)
	return c.get(ctx, q)
}

// setFilters 地区/运营商筛选,配置了才带。
func (c *Client) setFilters(q url.Values) {
	if c.area != "" {
		q.Set("area", c.area)
	}
	if c.isp != 0 {
		q.Set("isp", fmt.Sprintf("%d", c.isp))
	}
}

// get 发请求并解析,deadline 统一转成 UTC。
func (c *Client) get(ctx context.Context, q url.Values) ([]model.ProxyIP, error) {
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
		// tunpool 隧道型资源没有 deadline 字段:按默认有效期处理,
		// 到期后本地剔除,通道模式会经 /channels 重新对账补齐
		deadline := time.Now().Add(c.defaultTTL)
		if d.Deadline != "" {
			var err error
			deadline, err = parseDeadline(d.Deadline)
			if err != nil {
				return nil, fmt.Errorf("parse deadline %q of %s: %w", d.Deadline, d.Server, err)
			}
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
