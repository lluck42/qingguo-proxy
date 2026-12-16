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
	Log      Log      `yaml:"log"`
}

// 监听地址写死,不进配置文件:ProxyAddr 正向代理,AdminAddr 管理/状态接口。
const (
	ProxyAddr = ":4321"
	AdminAddr = ":4322"
)

type Provider struct {
	APIURL   string `yaml:"api_url"`
	Key      string `yaml:"key"`
	AuthUser string `yaml:"auth_user"` // 上游代理账密认证(青果"账密模式");白名单模式留空
	AuthPass string `yaml:"auth_pass"`
	// DefaultTTL 提取结果缺少 deadline 字段时(如 tunpool 隧道型资源)的假定有效期
	DefaultTTL time.Duration `yaml:"default_ttl"`
	Area       string        `yaml:"area"`
	ISP        int           `yaml:"isp"`
}

type Pool struct {
	MaxIPs       int           `yaml:"max_ips"`       // 同时持有的代理 IP 上限(有请求时一次提取补满到这里)
	ExpireMargin time.Duration `yaml:"expire_margin"` // 距 deadline 不足此值不再分配给新连接
}

type Checker struct {
	Enabled     bool          `yaml:"enabled"`
	Interval    time.Duration `yaml:"interval"`
	Timeout     time.Duration `yaml:"timeout"`
	URL         string        `yaml:"url"`
	Concurrency int           `yaml:"concurrency"`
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
// key 可被环境变量 QGNET_KEY 覆盖,避免密钥写进文件。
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
	if c.Pool.MaxIPs <= 0 {
		c.Pool.MaxIPs = 5
	}
	if c.Provider.DefaultTTL <= 0 {
		c.Provider.DefaultTTL = 5 * time.Minute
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
	if c.Checker.Concurrency <= 0 {
		c.Checker.Concurrency = 8
	}
	if c.Log.Level == "" {
		c.Log.Level = "info"
	}
	if env := os.Getenv("QGNET_KEY"); env != "" {
		c.Provider.Key = env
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
	if c.Pool.MaxIPs < 1 {
		return fmt.Errorf("pool.max_ips 必须 >= 1,当前: %d", c.Pool.MaxIPs)
	}
	return nil
}
