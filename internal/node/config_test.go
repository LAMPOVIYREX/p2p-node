package node

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestAdvancedConfig(t *testing.T) {
	for _, test := range []struct {
		name, yaml string
		valid      bool
	}{
		{"defaults", "", true},
		{"override", "replication_factor: 2\nrecord_ttl_ms: 4000\nrepublish_interval_ms: 2000\nfile_block_bytes: 1024\n", true},
		{"replication exceeds bucket", "replication_factor: 5\n", false},
		{"republish exceeds half ttl", "record_ttl_ms: 1000\n", false},
		{"hop limit", "tunnel_hop_limit: 3\n", false},
		{"failure threshold", "relay_failure_threshold: -1\n", false},
		{"record framing", "max_frame_payload: 3000000\n", false},
		{"file exceeds frame", "file_block_bytes: 49000\n", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "node.yaml")
			if err := os.WriteFile(path, []byte(test.yaml), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(path)
			if (err == nil) != test.valid {
				t.Fatalf("valid=%v got %v", test.valid, err)
			}
			if test.name == "override" && (cfg.ReplicationFactor != 2 || cfg.RecordTTL() != 4*time.Second || cfg.FileBlockBytes != 1024) {
				t.Fatalf("overrides lost: %+v", cfg)
			}
		})
	}
}
