package node

import (
	"fmt"
	"os"
	"time"

	"github.com/LAMPOVIYREX/p2p-node/internal/transport"
	"gopkg.in/yaml.v3"
)

type Config struct {
	ReplicationFactor     int `yaml:"replication_factor"`
	RecordTTLMs           int `yaml:"record_ttl_ms"`
	RepublishIntervalMs   int `yaml:"republish_interval_ms"`
	TunnelTTLMs           int `yaml:"tunnel_ttl_ms"`
	MinRelays             int `yaml:"min_relays"`
	MaxRelays             int `yaml:"max_relays"`
	TunnelHopLimit        int `yaml:"tunnel_hop_limit"`
	RelayFailureThreshold int `yaml:"relay_failure_threshold"`
	MaxFileBytes          int `yaml:"max_file_bytes"`
	FileBlockBytes        int `yaml:"file_block_bytes"`
	FileTimeoutMs         int `yaml:"file_timeout_ms"`

	RefreshIntervalMs int      `yaml:"refresh_interval_ms"`
	NodeStateDir      string   `yaml:"node_state_dir"`
	ListenHost        string   `yaml:"listen_host"`
	ListenPort        int      `yaml:"listen_port"`
	BootstrapPeers    []string `yaml:"bootstrap_peers"`
	NodeIDBits        int      `yaml:"node_id_bits"`
	KBucketSize       int      `yaml:"k_bucket_size"`
	Alpha             int      `yaml:"alpha"`
	ConnectTimeoutMs  int      `yaml:"connect_timeout_ms"`
	ReadTimeoutMs     int      `yaml:"read_timeout_ms"`
	PingTimeoutMs     int      `yaml:"ping_timeout_ms"`
	MaxFramePayload   int      `yaml:"max_frame_payload"`
	ProtocolVersion   int      `yaml:"protocol_version"`
	LogLevel          string   `yaml:"log_level"`
	AdvertiseHost     string   `yaml:"advertise_host"`

	// TunnelHealthIntervalMs — период проверки живости ретрансляторов
	// активных туннелей (этап 5, E5-6). 0 означает значение по умолчанию.
	TunnelHealthIntervalMs int `yaml:"tunnel_health_interval_ms"`

	// TunnelPoolSize — количество активных туннелей к одному получателю
	// для переключения без прямого fallback (этап 5, E5-8). 0 = значение по умолчанию.
	TunnelPoolSize int    `yaml:"tunnel_pool_size"`
	RelaySelection string `yaml:"relay_selection"`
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

	if err := c.applyDefaults(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) applyDefaults() error {
	values := []struct {
		name          string
		value         *int
		def, min, max int
	}{
		{"replication_factor", &c.ReplicationFactor, 3, 1, 256},
		{"record_ttl_ms", &c.RecordTTLMs, 300000, 2, 86400000},
		{"republish_interval_ms", &c.RepublishIntervalMs, 120000, 1, 43200000},
		{"refresh_interval_ms", &c.RefreshIntervalMs, 60000, 1, 86400000},
		{"tunnel_ttl_ms", &c.TunnelTTLMs, 300000, 1, 86400000},
		{"min_relays", &c.MinRelays, 3, 2, 32},
		{"max_relays", &c.MaxRelays, 5, 2, 32},
		{"tunnel_hop_limit", &c.TunnelHopLimit, 32, 3, 255},
		{"relay_failure_threshold", &c.RelayFailureThreshold, 1, 1, 100},
		{"tunnel_health_interval_ms", &c.TunnelHealthIntervalMs, 2000, 1, 86400000},
		{"tunnel_pool_size", &c.TunnelPoolSize, 3, 1, 32},
		{"max_file_bytes", &c.MaxFileBytes, maxFileSize, 1, 64 << 20},
		{"file_block_bytes", &c.FileBlockBytes, fileBlockSize, 1, 48 << 10},
		{"file_timeout_ms", &c.FileTimeoutMs, 120000, 1, 86400000},
		{"connect_timeout_ms", &c.ConnectTimeoutMs, 3000, 1, 86400000},
		{"read_timeout_ms", &c.ReadTimeoutMs, 5000, 1, 86400000},
		{"ping_timeout_ms", &c.PingTimeoutMs, 5000, 1, 86400000},
		{"alpha", &c.Alpha, 3, 1, 256},
		{"k_bucket_size", &c.KBucketSize, 4, 1, 256},
		{"node_id_bits", &c.NodeIDBits, 256, 256, 256},
	}
	for _, entry := range values {
		if *entry.value == 0 {
			*entry.value = entry.def
		}
		if *entry.value < entry.min || *entry.value > entry.max {
			return fmt.Errorf("%s must be in %d..%d", entry.name, entry.min, entry.max)
		}
	}
	if c.MinRelays > c.MaxRelays || c.TunnelHopLimit <= c.MaxRelays {
		return fmt.Errorf("require min_relays <= max_relays < tunnel_hop_limit")
	}
	if c.RepublishIntervalMs > c.RecordTTLMs/2 || c.ReplicationFactor > c.KBucketSize {
		return fmt.Errorf("republish interval must be at most half TTL and replication factor at most k")
	}
	switch c.RelaySelection {
	case "", "rating", "random":
	default:
		return fmt.Errorf("unknown relay_selection: %q", c.RelaySelection)
	}
	if c.MaxFramePayload == 0 {
		c.MaxFramePayload = transport.MaxFramePayload
	}
	if c.ProtocolVersion == 0 {
		c.ProtocolVersion = transport.ProtocolVersion
	}
	if c.MaxFramePayload < 256 || c.MaxFramePayload > 2*1024*1024-40 {
		return fmt.Errorf("max_frame_payload out of secure record range: %d", c.MaxFramePayload)
	}
	if c.ProtocolVersion != transport.ProtocolVersion {
		return fmt.Errorf("unsupported protocol_version: %d", c.ProtocolVersion)
	}
	// File data is base64 encoded inside JSON, then encrypted and encoded again.
	encodedBlock := 4*((4*((c.FileBlockBytes+2)/3)+1024+28+2)/3) + 256
	if c.FileBlockBytes > c.MaxFileBytes || encodedBlock > c.MaxFramePayload {
		return fmt.Errorf("file block must fit file and encrypted frame limits")
	}
	if c.AdvertiseHost == "" {
		c.AdvertiseHost = c.ListenHost
	}
	return nil
}

func (c *Config) RecordTTL() time.Duration { return time.Duration(c.RecordTTLMs) * time.Millisecond }
func (c *Config) TunnelTTL() time.Duration { return time.Duration(c.TunnelTTLMs) * time.Millisecond }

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

// TunnelPool — количество активных туннелей в пуле к одному получателю (E5-8).
func (c *Config) TunnelPool() int {
	if c.TunnelPoolSize <= 0 {
		return 3
	}
	return c.TunnelPoolSize
}

func (c *Config) RefreshInterval() time.Duration {
	if c.RefreshIntervalMs == 0 {
		return time.Minute
	}
	return time.Duration(c.RefreshIntervalMs) * time.Millisecond
}
