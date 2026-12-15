// Package config 加载并校验网关的 YAML 配置。
package config

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Provider Provider `yaml:"provider"`
	Pool     Pool     `yaml:"pool"`
	Checker  Checker  `yaml:"checker"`
	Server   Server   `yaml:"server"`
	Database Database `yaml:"database"`
	Log      Log      `yaml:"log"`
}

type Provider struct {
	APIURL   string        `yaml:"api_url"`
	Key      string        `yaml:"key"`
	AuthUser string        `yaml:"auth_user"` // 上游代理账密认证(青果"账密模式");白名单模式留空
	AuthPass string        `yaml:"auth_pass"`
	// Mode 提取模式:channel=通道提取(按空闲通道数补齐,自动调 /channels);
	// 留空=固定节奏提取(每 interval 提 num 个)
	Mode     string        `yaml:"mode"`
	Channels int           `yaml:"channels"` // 通道模式:通道总数兜底值;0=自动查询
	Num      int           `yaml:"num"`      // 每次提取个数(固定模式/通道模式单次上限)
	Interval time.Duration `yaml:"interval"` // 提取间隔
	// DefaultTTL 提取结果缺少 deadline 字段时(如 tunpool 隧道型资源)的假定有效期
	DefaultTTL time.Duration `yaml:"default_ttl"`
	Area       string        `yaml:"area"`
	ISP        int           `yaml:"isp"`
}

type Pool struct {
	MinAvailable int           `yaml:"min_available"` // 可用数低于此值立即触发补拉
	ExpireMargin time.Duration `yaml:"expire_margin"` // 距 deadline 不足此值视为过期
}

type Checker struct {
	Enabled       bool          `yaml:"enabled"`
	Interval      time.Duration `yaml:"interval"`
	Timeout       time.Duration `yaml:"timeout"`
	URL           string        `yaml:"url"`
	FailThreshold int           `yaml:"fail_threshold"` // 连续失败达阈值剔除
	Concurrency   int           `yaml:"concurrency"`
}

type Server struct {
	ProxyAddr string `yaml:"proxy_addr"` // 正向代理监听地址
	AdminAddr string `yaml:"admin_addr"` // 管理/状态接口监听地址
}

type Database struct {
	Path string `yaml:"path"`
}

type Log struct {
	Level string `yaml:"level"`
}

// DefaultPath 按优先级查找默认配置文件:当前目录 config.yaml → 可执行文件所在目录 config.yaml。
// 都不存在返回空串,由调用方给出明确报错。
func DefaultPath() string {
	if _, err := os.Stat("config.yaml"); err == nil {
		return "config.yaml"
	}
	if exe, err := os.Executable(); err == nil {
		p := filepath.Join(filepath.Dir(exe), "config.yaml")
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return ""
}

// Load 读取 path 指定的 YAML 配置,未设置的字段填默认值。
// key 可被环境变量 QGNET_KEY 覆盖,避免密钥写进文件;admin_addr 可被 ADMIN_ADDR 覆盖(Docker 部署用)。
func Load(path string) (*Config, error) {
	cfg := &Config{}
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read config: %w", err)
		}
		if err := yaml.Unmarshal(data, cfg); err != nil {
			return nil, fmt.Errorf("parse config %s: %w", path, err)
		}
	}
	cfg.applyDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (c *Config) applyDefaults() {
	if c.Provider.APIURL == "" {
		c.Provider.APIURL = "https://share.proxy.qg.net/get"
	}
	if c.Provider.Num <= 0 {
		c.Provider.Num = 5
	}
	if c.Provider.Interval <= 0 {
		c.Provider.Interval = 30 * time.Second
	}
	if c.Provider.DefaultTTL <= 0 {
		c.Provider.DefaultTTL = 5 * time.Minute
	}
	if c.Pool.MinAvailable <= 0 {
		c.Pool.MinAvailable = 3
	}
	if c.Pool.ExpireMargin <= 0 {
		c.Pool.ExpireMargin = 30 * time.Second
	}
	if c.Checker.Interval <= 0 {
		c.Checker.Interval = 30 * time.Second
	}
	if c.Checker.Timeout <= 0 {
		c.Checker.Timeout = 5 * time.Second
	}
	if c.Checker.URL == "" {
		c.Checker.URL = "https://www.baidu.com"
	}
	if c.Checker.FailThreshold <= 0 {
		c.Checker.FailThreshold = 3
	}
	if c.Checker.Concurrency <= 0 {
		c.Checker.Concurrency = 8
	}
	if c.Server.ProxyAddr == "" {
		c.Server.ProxyAddr = ":8080"
	}
	if c.Server.AdminAddr == "" {
		c.Server.AdminAddr = "127.0.0.1:8081"
	}
	if c.Database.Path == "" {
		c.Database.Path = "data/proxy.db"
	}
	if c.Log.Level == "" {
		c.Log.Level = "info"
	}
	if env := os.Getenv("QGNET_KEY"); env != "" {
		c.Provider.Key = env
	}
	// 容器里监听 127.0.0.1 时端口映射不到宿主机:Docker 部署用环境变量把管理接口改绑 0.0.0.0,
	// 仅本机访问由 compose 的端口映射(127.0.0.1:8081:8081)保证
	if env := os.Getenv("ADMIN_ADDR"); env != "" {
		c.Server.AdminAddr = env
	}
}

func (c *Config) validate() error {
	if c.Provider.Key == "" {
		return fmt.Errorf("provider.key 未配置(yaml 或环境变量 QGNET_KEY)")
	}
	// 账密必须成对:只填一半意味着认证配置错误(空 user 会导致网关完全不带认证)
	if (c.Provider.AuthUser == "") != (c.Provider.AuthPass == "") {
		return fmt.Errorf("provider.auth_user 与 auth_pass 必须成对配置:账密认证两者都填,白名单认证两者都留空")
	}
	if c.Provider.Mode != "" && c.Provider.Mode != "channel" {
		return fmt.Errorf("provider.mode 仅支持 channel(通道提取)或留空(固定节奏),当前: %q", c.Provider.Mode)
	}
	return nil
}
