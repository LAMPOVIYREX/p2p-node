package node

import (
	"fmt"
	"os"
	"time"

	"github.com/LAMPOVIYREX/p2p-node/internal/transport"
	"gopkg.in/yaml.v3"
)

type Config struct {
	NodeStateDir     string   `yaml:"node_state_dir"`
	ListenHost       string   `yaml:"listen_host"`
	ListenPort       int      `yaml:"listen_port"`
	BootstrapPeers   []string `yaml:"bootstrap_peers"`
	NodeIDBits       int      `yaml:"node_id_bits"`
	KBucketSize      int      `yaml:"k_bucket_size"`
	Alpha            int      `yaml:"alpha"`
	ConnectTimeoutMs int      `yaml:"connect_timeout_ms"`
	ReadTimeoutMs    int      `yaml:"read_timeout_ms"`
	PingTimeoutMs    int      `yaml:"ping_timeout_ms"`
	MaxFramePayload  int      `yaml:"max_frame_payload"`
	ProtocolVersion  int      `yaml:"protocol_version"`
	LogLevel         string   `yaml:"log_level"`
	AdvertiseHost    string   `yaml:"advertise_host"`

	// TunnelHealthIntervalMs — период проверки живости ретрансляторов
	// активных туннелей (этап 5, E5-6). 0 означает значение по умолчанию.
	TunnelHealthIntervalMs int `yaml:"tunnel_health_interval_ms"`
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := yaml.Unmarshal(data, &c); err != nil {
		return nil, err
	}

	if c.MaxFramePayload == 0 {
		c.MaxFramePayload = transport.MaxFramePayload
	}
	if c.ProtocolVersion == 0 {
		c.ProtocolVersion = transport.ProtocolVersion
	}
	if c.MaxFramePayload < 256 || c.MaxFramePayload > 16*1024*1024 {
		return nil, fmt.Errorf("max_frame_payload out of range: %d (must be 256..16777216)", c.MaxFramePayload)
	}
	if c.ProtocolVersion < 1 || c.ProtocolVersion > 255 {
		return nil, fmt.Errorf("protocol_version out of range: %d (must be 1..255)", c.ProtocolVersion)
	}

	if c.NodeIDBits != 0 && c.NodeIDBits != 256 {
		return nil, fmt.Errorf("node_id_bits must be 256")
	}
	if c.Alpha == 0 {
		c.Alpha = 3
	}
	if c.KBucketSize == 0 {
		c.KBucketSize = 4
	}
	if c.AdvertiseHost == "" {
		c.AdvertiseHost = c.ListenHost
	}
	return &c, nil
}

func (c *Config) ConnectTimeout() time.Duration {
	return time.Duration(c.ConnectTimeoutMs) * time.Millisecond
}
func (c *Config) ReadTimeout() time.Duration {
	return time.Duration(c.ReadTimeoutMs) * time.Millisecond
}
func (c *Config) PingTimeout() time.Duration {
	return time.Duration(c.PingTimeoutMs) * time.Millisecond
}

// TunnelDataTimeout — тайм-аут RPC для туннельных сообщений. Туннельная
// доставка идёт через несколько хопов, поэтому берём ReadTimeout с запасом.
func (c *Config) TunnelDataTimeout() time.Duration {
	return time.Duration(c.ReadTimeoutMs) * time.Millisecond
}

// TunnelHealthInterval — период проверки живости ретрансляторов (E5-6).
func (c *Config) TunnelHealthInterval() time.Duration {
	if c.TunnelHealthIntervalMs <= 0 {
		return 2 * time.Second
	}
	return time.Duration(c.TunnelHealthIntervalMs) * time.Millisecond
}
