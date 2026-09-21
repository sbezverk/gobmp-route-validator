package rpki

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sbezverk/gobmp-route-validator/pkg/snapshot"
)

func TestSnapshotManagerLoadsVRPFileAfterItAppears(t *testing.T) {
	file := filepath.Join(t.TempDir(), "vrps.json")
	cfg := testValidatorConfig(file, time.Hour, 24*time.Hour)
	cfg.SnapshotConfig.LoadRetryInterval = 5 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	v, err := NewValidator(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}

	initial, err := v.Validate(&Route{Prefix: "10.0.0.0", PrefixLen: 8, OriginAS: 65000})
	if err != nil {
		t.Fatalf("initial Validate() error=%v", err)
	}
	if initial.State != UnknownState || initial.SnapshotState != snapshot.SnapshotUnavailable {
		t.Fatalf("initial validation=(%s,%s), want (unknown,unavailable)", initial.State, initial.SnapshotState)
	}

	writeVRPFile(t, file, validVRPJSON("AS65000", "10.0.0.0/8", 24))
	waitForValidation(t, v, Route{Prefix: "10.0.0.0", PrefixLen: 8, OriginAS: 65000}, ValidState, snapshot.SnapshotFresh)
}

func TestSnapshotManagerMarksInstalledVRPStoreStale(t *testing.T) {
	file := writeTempVRPJSON(t, validVRPJSON("AS65000", "10.0.0.0/8", 24))
	cfg := testValidatorConfig(file, 20*time.Millisecond, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	v, err := NewValidator(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}
	waitForSnapshotState(t, v, snapshot.SnapshotStale)
	waitForValidation(t, v, Route{Prefix: "10.0.0.0", PrefixLen: 8, OriginAS: 65000}, ValidState, snapshot.SnapshotStale)
}

func TestSnapshotManagerRefreshesInstalledVRPStore(t *testing.T) {
	file := writeTempVRPJSON(t, validVRPJSON("AS65000", "10.0.0.0/8", 24))
	cfg := testValidatorConfig(file, time.Hour, 24*time.Hour)
	cfg.SnapshotConfig.RefreshInterval = 20 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	v, err := NewValidator(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}
	waitForSnapshotState(t, v, snapshot.SnapshotFresh)

	writeVRPFile(t, file, validVRPJSON("AS65050", "10.0.0.0/8", 24))
	waitForValidation(t, v, Route{Prefix: "10.0.0.0", PrefixLen: 8, OriginAS: 65050}, ValidState, snapshot.SnapshotFresh)

	stats := v.GetStatsSnapshot()
	if stats.SnapshotStats.SnapshotSwapsTotal < 2 {
		t.Fatalf("snapshot swaps=%d, want at least 2", stats.SnapshotStats.SnapshotSwapsTotal)
	}
}

func TestSnapshotManagerKeepsInstalledVRPStoreWhenRefreshFails(t *testing.T) {
	file := writeTempVRPJSON(t, validVRPJSON("AS65000", "10.0.0.0/8", 24))
	cfg := testValidatorConfig(file, time.Hour, 24*time.Hour)
	cfg.SnapshotConfig.RefreshInterval = 10 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	v, err := NewValidator(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}
	waitForSnapshotState(t, v, snapshot.SnapshotFresh)

	writeVRPFile(t, file, `not-json`)
	waitForRefreshFailure(t, v)
	waitForValidation(t, v, Route{Prefix: "10.0.0.0", PrefixLen: 8, OriginAS: 65000}, ValidState, snapshot.SnapshotFresh)

	stats := v.GetStatsSnapshot()
	if stats.RPKISnapshotVRPsTotal != 1 || stats.RPKISnapshotIPv4VRPsTotal != 1 {
		t.Fatalf("installed counts=(%d,%d), want (1,1)", stats.RPKISnapshotVRPsTotal, stats.RPKISnapshotIPv4VRPsTotal)
	}
}

func waitForValidation(t *testing.T, v *Validator, route Route, wantState ValidationState, wantSnapshotState snapshot.SnapshotState) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var last ValidationResult
	var lastErr error
	for time.Now().Before(deadline) {
		last, lastErr = v.Validate(&route)
		if lastErr == nil && last.State == wantState && last.SnapshotState == wantSnapshotState {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("validation=(%s,%s,%q) error=%v, want (%s,%s)", last.State, last.SnapshotState, last.Reason, lastErr, wantState, wantSnapshotState)
}

func waitForRefreshFailure(t *testing.T, v *Validator) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if v.GetStatsSnapshot().SnapshotStats.SnapshotRefreshFailureTotal > 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("snapshot refresh failure counter was not incremented")
}

func writeVRPFile(t *testing.T, file, contents string) {
	t.Helper()
	if err := os.WriteFile(file, []byte(contents), 0o600); err != nil {
		t.Fatalf("WriteFile(%q) error=%v", file, err)
	}
}
