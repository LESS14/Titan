package config

import (
	"encoding/json"
	"os"
	"time"
)

var Current AppConfig

type AppConfig struct {
	Network NetworkConfig `json:"network"`
	System  SystemConfig  `json:"system"`
}

type NetworkConfig struct {
	MaxConcurrentJobs int    `json:"max_concurrent_episodes"`
	HLSConcurrency    int    `json:"hls_concurrency"`
	TimeoutSeconds    int    `json:"connect_timeout_seconds"`
	UserAgent         string `json:"user_agent"`
	InsecureTLS       bool   `json:"insecure_tls_skip_verify"`
	RateLimitMs       int    `json:"rate_limit_ms"`
}

type SystemConfig struct {
	BufferSizeKB       int  `json:"buffer_size_kb"`
	MaxSegmentRAMMB    int  `json:"max_segment_ram_mb"`
	ChunksPerFile      int  `json:"chunks_per_file"`
	AllowSkipSegments  bool `json:"allow_skip_segments"`
	PipelineIntervalMs int  `json:"pipeline_interval_ms"`
}

func Load(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, &Current); err != nil {
		return err
	}
	Current.Sanitize()
	return nil
}

func (c *AppConfig) Sanitize() {
	if c.Network.MaxConcurrentJobs <= 0 {
		c.Network.MaxConcurrentJobs = 3
	}
	if c.Network.HLSConcurrency <= 0 {
		c.Network.HLSConcurrency = 8
	}
	if c.Network.TimeoutSeconds <= 0 {
		c.Network.TimeoutSeconds = 30
	}
	if c.System.ChunksPerFile <= 0 {
		c.System.ChunksPerFile = 4
	}
	if c.Network.RateLimitMs < 0 {
		c.Network.RateLimitMs = 0
	}
	if c.System.PipelineIntervalMs <= 0 {
		c.System.PipelineIntervalMs = 50
	}

	if c.Network.UserAgent == "" {
		c.Network.UserAgent = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36"
	}
}

func (c *AppConfig) GetTimeout() time.Duration {
	return time.Duration(c.Network.TimeoutSeconds) * time.Second
}

func (c *AppConfig) GetPipelineInterval() time.Duration {
	return time.Duration(c.System.PipelineIntervalMs) * time.Millisecond
}

func (c *AppConfig) GetMaxSegmentBytes() int64 {
	if c.System.MaxSegmentRAMMB <= 0 {
		return 64 * 1024 * 1024
	}
	return int64(c.System.MaxSegmentRAMMB) * 1024 * 1024
}
