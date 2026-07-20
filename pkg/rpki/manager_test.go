package rpki

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestStartRejectsNilValidator(t *testing.T) {
	var validator *Validator

	if err := validator.Start(context.Background()); err == nil {
		t.Fatal("Start() error=nil, want error")
	}
}

func TestValidateUnavailablePreservesSnapshotStatus(t *testing.T) {
	validator := &Validator{}
	state := SnapshotExpired
	validator.SnapshotStatus.Store(&state)

	got, err := validator.Validate(&Route{
		Prefix:    "10.0.0.0",
		PrefixLen: 8,
		OriginAS:  65000,
	})
	if !errors.Is(err, RPKIErrValidatorNotInitialized) {
		t.Fatalf("Validate() error=%v, want errors.Is(..., %v)", err, RPKIErrValidatorNotInitialized)
	}
	if got.State != Unavailable {
		t.Fatalf("Validate() state=%v, want %v", got.State, Unavailable)
	}
	if got.SnapshotStatus != SnapshotExpired {
		t.Fatalf("Validate() snapshot status=%v, want %v", got.SnapshotStatus, SnapshotExpired)
	}
}

func TestManagerLoadsSnapshotAfterInitialFileAppears(t *testing.T) {
	file := filepath.Join(t.TempDir(), "vrps.json")
	cfg := newManagerTestConfig(file)
	cfg.LoadRetryInterval = 10 * time.Millisecond

	validator, err := NewValidator(cfg, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}
	assertUnavailableValidator(t, validator)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := validator.Start(ctx); err != nil {
		t.Fatalf("Start() error=%v", err)
	}

	writeVRPFile(t, file, testVRPJSON("AS65000", "10.0.0.0/8", 24))

	waitForValidation(t, validator, Route{
		Prefix:    "10.0.0.0",
		PrefixLen: 8,
		OriginAS:  65000,
	}, Valid, SnapshotFresh)
}

func TestManagerMarksSnapshotStale(t *testing.T) {
	file := filepath.Join(t.TempDir(), "vrps.json")
	writeVRPFile(t, file, testVRPJSON("AS65000", "10.0.0.0/8", 24))

	cfg := newManagerTestConfig(file)
	cfg.RefreshInterval = time.Hour
	cfg.StaleAfter = 20 * time.Millisecond
	cfg.ExpireAfter = time.Hour

	validator := newManagerTestValidator(t, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := validator.Start(ctx); err != nil {
		t.Fatalf("Start() error=%v", err)
	}

	waitForValidation(t, validator, Route{
		Prefix:    "10.0.0.0",
		PrefixLen: 8,
		OriginAS:  65000,
	}, Valid, SnapshotStale)
}

func TestManagerUsesLoadedTimeWhenGeneratedTimeIsFuture(t *testing.T) {
	file := filepath.Join(t.TempDir(), "vrps.json")
	writeVRPFile(t, file, testVRPJSONGeneratedAt(time.Now().Add(time.Hour), "AS65000", "10.0.0.0/8", 24))

	cfg := newManagerTestConfig(file)
	cfg.RefreshInterval = time.Hour
	cfg.StaleAfter = 20 * time.Millisecond
	cfg.ExpireAfter = time.Hour

	validator := newManagerTestValidator(t, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := validator.Start(ctx); err != nil {
		t.Fatalf("Start() error=%v", err)
	}

	waitForValidation(t, validator, Route{
		Prefix:    "10.0.0.0",
		PrefixLen: 8,
		OriginAS:  65000,
	}, Valid, SnapshotStale)
}

func TestStatsUsesLoadedTimeWhenGeneratedTimeIsFuture(t *testing.T) {
	file := filepath.Join(t.TempDir(), "vrps.json")
	writeVRPFile(t, file, testVRPJSONGeneratedAt(time.Now().Add(time.Hour), "AS65000", "10.0.0.0/8", 24))

	validator := newManagerTestValidator(t, newManagerTestConfig(file))
	snapshot := validator.snapshot.Load()
	snapshot.LoadedAt = time.Now().Add(-2 * time.Minute)

	stats := validator.GetStatsSnapshot()
	if stats.RPKISnapshotAgeSeconds <= 0 {
		t.Fatalf("snapshot age seconds=%d, want positive age from loaded time", stats.RPKISnapshotAgeSeconds)
	}
}

func TestManagerMarksSnapshotUnavailableWhenFileDisappears(t *testing.T) {
	file := filepath.Join(t.TempDir(), "vrps.json")
	writeVRPFile(t, file, testVRPJSON("AS65000", "10.0.0.0/8", 24))

	cfg := newManagerTestConfig(file)
	cfg.RefreshInterval = time.Hour
	cfg.StaleAfter = time.Hour
	cfg.ExpireAfter = 20 * time.Millisecond

	validator := newManagerTestValidator(t, cfg)
	if err := os.Remove(file); err != nil {
		t.Fatalf("Remove(%q) error=%v", file, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := validator.Start(ctx); err != nil {
		t.Fatalf("Start() error=%v", err)
	}

	waitForValidation(t, validator, Route{
		Prefix:    "10.0.0.0",
		PrefixLen: 8,
		OriginAS:  65000,
	}, Unavailable, SnapshotUnavailable)
}

func TestManagerMarksSnapshotExpiredAndValidationUnavailable(t *testing.T) {
	file := filepath.Join(t.TempDir(), "vrps.json")
	writeVRPFile(t, file, testVRPJSON("AS65000", "10.0.0.0/8", 24))

	cfg := newManagerTestConfig(file)
	cfg.RefreshInterval = time.Hour
	cfg.StaleAfter = time.Hour
	cfg.ExpireAfter = 20 * time.Millisecond

	validator := newManagerTestValidator(t, cfg)
	writeVRPFile(t, file, `not-json`)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := validator.Start(ctx); err != nil {
		t.Fatalf("Start() error=%v", err)
	}

	waitForValidation(t, validator, Route{
		Prefix:    "10.0.0.0",
		PrefixLen: 8,
		OriginAS:  65000,
	}, Unavailable, SnapshotExpired)
}

func TestManagerRefreshesSnapshotFromFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "vrps.json")
	writeVRPFile(t, file, testVRPJSON("AS65000", "10.0.0.0/8", 24))

	cfg := newManagerTestConfig(file)
	cfg.RefreshInterval = 20 * time.Millisecond
	cfg.StaleAfter = time.Hour
	cfg.ExpireAfter = time.Hour

	validator := newManagerTestValidator(t, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := validator.Start(ctx); err != nil {
		t.Fatalf("Start() error=%v", err)
	}

	writeVRPFile(t, file, testVRPJSON("AS65050", "10.0.0.0/8", 24))

	waitForValidation(t, validator, Route{
		Prefix:    "10.0.0.0",
		PrefixLen: 8,
		OriginAS:  65050,
	}, Valid, SnapshotFresh)
}

func TestManagerKeepsExistingSnapshotWhenRefreshFails(t *testing.T) {
	file := filepath.Join(t.TempDir(), "vrps.json")
	writeVRPFile(t, file, testVRPJSON("AS65000", "10.0.0.0/8", 24))

	cfg := newManagerTestConfig(file)
	cfg.RefreshInterval = 10 * time.Millisecond
	cfg.StaleAfter = time.Hour
	cfg.ExpireAfter = time.Hour

	validator := newManagerTestValidator(t, cfg)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := validator.Start(ctx); err != nil {
		t.Fatalf("Start() error=%v", err)
	}

	writeVRPFile(t, file, testVRPJSON("AS65050", "10.0.0.0/8", 7))
	time.Sleep(50 * time.Millisecond)

	got, err := validator.Validate(&Route{
		Prefix:    "10.0.0.0",
		PrefixLen: 8,
		OriginAS:  65000,
	})
	if err != nil {
		t.Fatalf("Validate() error=%v", err)
	}
	if got.State != Valid {
		t.Fatalf("Validate() state=%v, want %v", got.State, Valid)
	}
	if got.SnapshotStatus != SnapshotFresh {
		t.Fatalf("Validate() snapshot status=%v, want %v", got.SnapshotStatus, SnapshotFresh)
	}
}

func newManagerTestConfig(file string) *ValidatorConfig {
	return &ValidatorConfig{
		SourceType:        "file",
		SourceFormat:      "json",
		VRPFile:           file,
		LoadRetryInterval: 10 * time.Millisecond,
		RefreshInterval:   time.Hour,
		StaleAfter:        time.Hour,
		ExpireAfter:       time.Hour,
		RequireInitial:    false,
	}
}

func newManagerTestValidator(t *testing.T, cfg *ValidatorConfig) *Validator {
	t.Helper()

	validator, err := NewValidator(cfg, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}
	if validator.snapshot.Load() == nil || validator.snapshot.Load().table == nil {
		t.Fatal("validator snapshot table is nil")
	}

	return validator
}

func waitForValidation(t *testing.T, validator *Validator, route Route, state ValidationState, snapshotStatus SnapshotState) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	var lastState ValidationState
	var lastSnapshotStatus SnapshotState
	var lastErr error
	for time.Now().Before(deadline) {
		got, err := validator.Validate(&route)
		lastState = got.State
		lastSnapshotStatus = got.SnapshotStatus
		lastErr = err
		if got.State == state && got.SnapshotStatus == snapshotStatus {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("condition not met: state=%v status=%v err=%v, want state=%v status=%v",
		lastState, lastSnapshotStatus, lastErr, state, snapshotStatus)
}

func writeVRPFile(t *testing.T, file string, contents string) {
	t.Helper()

	if err := os.WriteFile(file, []byte(contents), 0o600); err != nil {
		t.Fatalf("WriteFile(%q) error=%v", file, err)
	}
}

func testVRPJSON(asn string, prefix string, maxLength int) string {
	return testVRPJSONGeneratedAt(time.Now().UTC(), asn, prefix, maxLength)
}

func testVRPJSONGeneratedAt(generatedAt time.Time, asn string, prefix string, maxLength int) string {
	generatedAt = generatedAt.UTC().Truncate(time.Second)
	return fmt.Sprintf(`{
  "metadata": {"generated": %d, "generatedTime": %q},
  "roas": [{"asn": %q, "prefix": %q, "maxLength": %d, "ta": "test"}]
}`, generatedAt.Unix(), generatedAt.Format(time.RFC3339), asn, prefix, maxLength)
}
