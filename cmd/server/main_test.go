package main

import (
	"strings"
	"testing"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/store"
	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/wal"
)

func env(kv map[string]string) func(string) string {
	return func(k string) string { return kv[k] }
}

func TestPersistenceIsOffUnlessDataDirIsSet(t *testing.T) {
	for name, kv := range map[string]map[string]string{
		"nothing set": {},
		"blank":       {"DATA_DIR": "   "},
		"only ADDR":   {"ADDR": ":9"},
	} {
		got, err := persistenceConfig(env(kv))
		if err != nil || got != nil {
			t.Fatalf("%s: got %+v, %v; want persistence disabled", name, got, err)
		}
	}
}

func TestPersistenceDefaultsToAlways(t *testing.T) {
	got, err := persistenceConfig(env(map[string]string{"DATA_DIR": "/data"}))
	if err != nil || got == nil || got.Dir != "/data" || got.Policy != wal.SyncAlways || got.Interval != 0 {
		t.Fatalf("got %+v, %v", got, err)
	}
}

func TestPersistencePolicies(t *testing.T) {
	cases := []struct {
		kv       map[string]string
		policy   wal.SyncPolicy
		interval time.Duration
	}{
		{map[string]string{"FSYNC_POLICY": "always"}, wal.SyncAlways, 0},
		{map[string]string{"FSYNC_POLICY": " ALWAYS "}, wal.SyncAlways, 0},
		{map[string]string{"FSYNC_POLICY": "none"}, wal.SyncNone, 0},
		{map[string]string{"FSYNC_POLICY": "interval"}, wal.SyncInterval, 100 * time.Millisecond},
		{map[string]string{"FSYNC_POLICY": "interval", "FSYNC_INTERVAL": "250ms"}, wal.SyncInterval, 250 * time.Millisecond},
		{map[string]string{"FSYNC_POLICY": "interval", "FSYNC_INTERVAL": "2s"}, wal.SyncInterval, 2 * time.Second},
	}
	for _, tc := range cases {
		kv := map[string]string{"DATA_DIR": "/d"}
		for k, v := range tc.kv {
			kv[k] = v
		}
		got, err := persistenceConfig(env(kv))
		if err != nil || got.Policy != tc.policy || got.Interval != tc.interval {
			t.Fatalf("%v: got %+v, %v; want policy %v interval %v", tc.kv, got, err, tc.policy, tc.interval)
		}
	}
}

// Anything that would silently change or disable persistence is an error.
func TestPersistenceMisconfigurationIsRejected(t *testing.T) {
	cases := map[string]map[string]string{
		"policy without a data dir":   {"FSYNC_POLICY": "always"},
		"interval without a data dir": {"FSYNC_INTERVAL": "1s"},
		"unknown policy":              {"DATA_DIR": "/d", "FSYNC_POLICY": "sometimes"},
		"interval with always":        {"DATA_DIR": "/d", "FSYNC_INTERVAL": "1s"},
		"interval with none":          {"DATA_DIR": "/d", "FSYNC_POLICY": "none", "FSYNC_INTERVAL": "1s"},
		"unparsable interval":         {"DATA_DIR": "/d", "FSYNC_POLICY": "interval", "FSYNC_INTERVAL": "soon"},
		"zero interval":               {"DATA_DIR": "/d", "FSYNC_POLICY": "interval", "FSYNC_INTERVAL": "0s"},
		"negative interval":           {"DATA_DIR": "/d", "FSYNC_POLICY": "interval", "FSYNC_INTERVAL": "-5s"},
	}
	for name, kv := range cases {
		got, err := persistenceConfig(env(kv))
		if err == nil || got != nil {
			t.Fatalf("%s: got %+v, %v; want an error", name, got, err)
		}
	}
	if _, err := persistenceConfig(env(map[string]string{"DATA_DIR": "/d", "FSYNC_POLICY": "sometimes"})); !strings.Contains(err.Error(), "sometimes") {
		t.Fatalf("the error should quote the bad value, got %v", err)
	}
}

func TestEnvOrFallsBackOnlyWhenEmpty(t *testing.T) {
	if got := envOr(env(map[string]string{"ADDR": ":1"}), "ADDR", ":8080"); got != ":1" {
		t.Fatalf("got %q", got)
	}
	if got := envOr(env(nil), "ADDR", ":8080"); got != ":8080" {
		t.Fatalf("got %q", got)
	}
}

// The configuration produced here must be accepted by the store layer.
func TestConfigurationIsAcceptedByTheStore(t *testing.T) {
	for _, p := range []string{"always", "none", "interval"} {
		opts, err := persistenceConfig(env(map[string]string{"DATA_DIR": t.TempDir(), "FSYNC_POLICY": p}))
		if err != nil {
			t.Fatal(err)
		}
		s, err := store.Open(opts.Options)
		if err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCompactionDefaults(t *testing.T) {
	got, err := persistenceConfig(env(map[string]string{"DATA_DIR": "/d"}))
	if err != nil || got.CompactBytes != 64<<20 || got.CompactEvery != 5*time.Second {
		t.Fatalf("got %+v, %v; want 64MiB checked every 5s", got, err)
	}
}

func TestCompactionSettings(t *testing.T) {
	cases := []struct {
		kv    map[string]string
		bytes int64
		every time.Duration
	}{
		{map[string]string{"COMPACT_BYTES": "1000"}, 1000, 5 * time.Second},
		{map[string]string{"COMPACT_BYTES": " 1000 ", "COMPACT_CHECK_INTERVAL": "250ms"}, 1000, 250 * time.Millisecond},
		{map[string]string{"COMPACT_CHECK_INTERVAL": "1m"}, 64 << 20, time.Minute},
		{map[string]string{"COMPACT_BYTES": "0"}, 0, 5 * time.Second},
	}
	for _, tc := range cases {
		kv := map[string]string{"DATA_DIR": "/d"}
		for k, v := range tc.kv {
			kv[k] = v
		}
		got, err := persistenceConfig(env(kv))
		if err != nil || got.CompactBytes != tc.bytes || got.CompactEvery != tc.every {
			t.Fatalf("%v: got %+v, %v; want %d bytes every %v", tc.kv, got, err, tc.bytes, tc.every)
		}
	}
}

func TestCompactionMisconfigurationIsRejected(t *testing.T) {
	cases := map[string]map[string]string{
		"bytes without a data dir":    {"COMPACT_BYTES": "1000"},
		"interval without a data dir": {"COMPACT_CHECK_INTERVAL": "1s"},
		"negative bytes":              {"DATA_DIR": "/d", "COMPACT_BYTES": "-1"},
		"unparsable bytes":            {"DATA_DIR": "/d", "COMPACT_BYTES": "64MiB"},
		"unparsable interval":         {"DATA_DIR": "/d", "COMPACT_CHECK_INTERVAL": "soon"},
		"zero interval":               {"DATA_DIR": "/d", "COMPACT_CHECK_INTERVAL": "0s"},
		"negative interval":           {"DATA_DIR": "/d", "COMPACT_CHECK_INTERVAL": "-1s"},
		"interval while disabled":     {"DATA_DIR": "/d", "COMPACT_BYTES": "0", "COMPACT_CHECK_INTERVAL": "1s"},
	}
	for name, kv := range cases {
		if got, err := persistenceConfig(env(kv)); err == nil || got != nil {
			t.Fatalf("%s: got %+v, %v; want an error", name, got, err)
		}
	}
}
