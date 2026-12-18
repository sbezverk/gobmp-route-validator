package snapshot

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type testStore struct {
	GeneratedAt string   `json:"generated_at"`
	Entries     []string `json:"entries"`
}

type testSnapshotBuilder struct {
	decodeErr   error
	checkErr    error
	afterDecode func(*testStore)
}

func (b testSnapshotBuilder) Decode(ctx context.Context, r io.Reader) (*testStore, SnapshotMetadata, error) {
	if b.decodeErr != nil {
		return nil, SnapshotMetadata{}, b.decodeErr
	}
	if err := ctx.Err(); err != nil {
		return nil, SnapshotMetadata{}, err
	}

	var store testStore
	if err := json.NewDecoder(r).Decode(&store); err != nil {
		return nil, SnapshotMetadata{}, err
	}
	if b.afterDecode != nil {
		b.afterDecode(&store)
	}

	var generatedAt time.Time
	if store.GeneratedAt != "" {
		var err error
		generatedAt, err = time.Parse(time.RFC3339Nano, store.GeneratedAt)
		if err != nil {
			return nil, SnapshotMetadata{}, err
		}
	}

	return &store, SnapshotMetadata{
		GeneratedAt:  generatedAt,
		EntriesCount: len(store.Entries),
	}, nil
}

func (b testSnapshotBuilder) Check(ctx context.Context, store *testStore) error {
	if b.checkErr != nil {
		return b.checkErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if store == nil {
		return errors.New("store is nil")
	}
	if len(store.Entries) == 0 {
		return errors.New("store has no entries")
	}

	return nil
}

func TestNewSnapshotManagerDefaultsNormalizesAndClonesConfig(t *testing.T) {
	urls := []string{"https://example.com/snapshot.json"}
	cfg := &SourceConfig{
		Name:         "test-snapshot",
		SourceType:   " URL ",
		SourceFormat: " JSON ",
		SourceURLs:   urls,
	}

	sm, err := NewSnapshotManager[testStore](cfg, testSnapshotBuilder{})
	if err != nil {
		t.Fatalf("NewSnapshotManager returned error: %v", err)
	}

	if sm.cfg == cfg {
		t.Fatal("manager retained caller config pointer")
	}
	if sm.cfg.SourceType != "url" {
		t.Fatalf("SourceType = %q, want url", sm.cfg.SourceType)
	}
	if sm.cfg.SourceFormat != "json" {
		t.Fatalf("SourceFormat = %q, want json", sm.cfg.SourceFormat)
	}
	if sm.cfg.SourceFile != "test-snapshot.json" {
		t.Fatalf("SourceFile = %q, want test-snapshot.json", sm.cfg.SourceFile)
	}
	if sm.cfg.LoadRetryInterval != time.Minute {
		t.Fatalf("LoadRetryInterval = %s, want %s", sm.cfg.LoadRetryInterval, time.Minute)
	}
	if sm.cfg.RefreshInterval != 15*time.Minute {
		t.Fatalf("RefreshInterval = %s, want %s", sm.cfg.RefreshInterval, 15*time.Minute)
	}
	if sm.cfg.StaleAfter != time.Hour {
		t.Fatalf("StaleAfter = %s, want %s", sm.cfg.StaleAfter, time.Hour)
	}
	if sm.cfg.ExpireAfter != 24*time.Hour {
		t.Fatalf("ExpireAfter = %s, want %s", sm.cfg.ExpireAfter, 24*time.Hour)
	}
	if sm.cfg.FetchTimeout != 120*time.Second {
		t.Fatalf("FetchTimeout = %s, want %s", sm.cfg.FetchTimeout, 120*time.Second)
	}
	if sm.cfg.MaxResponseBytes != 256*1024*1024 {
		t.Fatalf("MaxResponseBytes = %d, want %d", sm.cfg.MaxResponseBytes, 256*1024*1024)
	}
	if len(sm.cfg.parsedURLs) != 1 || sm.cfg.parsedURLs[0].Host != "example.com" {
		t.Fatalf("parsedURLs = %v, want example.com URL", sm.cfg.parsedURLs)
	}

	urls[0] = "https://changed.example.com/snapshot.json"
	cfg.SourceURLs[0] = "https://changed-again.example.com/snapshot.json"
	if sm.cfg.SourceURLs[0] != "https://example.com/snapshot.json" {
		t.Fatalf("manager SourceURLs changed after caller mutation: %q", sm.cfg.SourceURLs[0])
	}
}

func TestNewSnapshotManagerValidation(t *testing.T) {
	tests := []struct {
		name string
		cfg  *SourceConfig
	}{
		{
			name: "missing source type",
			cfg: &SourceConfig{
				Name:         "missing-source-type",
				SourceFormat: "json",
			},
		},
		{
			name: "invalid source type",
			cfg: &SourceConfig{
				Name:         "invalid-source-type",
				SourceType:   "socket",
				SourceFormat: "json",
			},
		},
		{
			name: "invalid source format",
			cfg: &SourceConfig{
				Name:         "invalid-source-format",
				SourceType:   "file",
				SourceFormat: "csv",
			},
		},
		{
			name: "url source without urls",
			cfg: &SourceConfig{
				Name:         "url-source-without-urls",
				SourceType:   "url",
				SourceFormat: "json",
			},
		},
		{
			name: "url source with non https url",
			cfg: &SourceConfig{
				Name:         "url-source-with-non-https-url",
				SourceType:   "url",
				SourceFormat: "json",
				SourceURLs:   []string{"http://example.com/snapshot.json"},
			},
		},
	}

	if _, err := NewSnapshotManager[testStore](nil, testSnapshotBuilder{}); err == nil {
		t.Fatal("NewSnapshotManager with nil config succeeded")
	}

	var nilBuilder SnapshotBuilder[testStore]
	if _, err := NewSnapshotManager[testStore](&SourceConfig{}, nilBuilder); err == nil {
		t.Fatal("NewSnapshotManager with nil builder succeeded")
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := NewSnapshotManager[testStore](tt.cfg, testSnapshotBuilder{}); err == nil {
				t.Fatal("NewSnapshotManager succeeded, want error")
			}
		})
	}
}

func TestNewSnapshotFromFile(t *testing.T) {
	generatedAt := time.Now().UTC().Add(-time.Minute)
	sourceFile := writeTestSnapshotFile(t, t.TempDir(), "source.json", generatedAt, []string{"one", "two"})
	sm := newTestManager(t, &SourceConfig{
		Name:           "file-snapshot",
		SourceType:     "file",
		SourceFormat:   "json",
		SourceFile:     sourceFile,
		RequireInitial: true,
	})

	snap, status, err := sm.newSnapshot(context.Background())
	if err != nil {
		t.Fatalf("newSnapshot returned error: %v", err)
	}
	if status != SnapshotFresh {
		t.Fatalf("status = %s, want %s", status, SnapshotFresh)
	}
	if snap == nil {
		t.Fatal("snapshot is nil")
	}
	if snap.Store == nil {
		t.Fatal("snapshot store is nil")
	}
	if snap.Source != sourceFile {
		t.Fatalf("Source = %q, want %q", snap.Source, sourceFile)
	}
	if snap.EntriesCount != 2 {
		t.Fatalf("EntriesCount = %d, want 2", snap.EntriesCount)
	}
	if snap.Metadata == nil {
		t.Fatal("Metadata is nil")
	}
	if !snap.Metadata.GeneratedAt.Equal(generatedAt) {
		t.Fatalf("GeneratedAt = %s, want %s", snap.Metadata.GeneratedAt, generatedAt)
	}
	if snap.ID == "" {
		t.Fatal("ID is empty")
	}
	if snap.LoadedAt.IsZero() {
		t.Fatal("LoadedAt is zero")
	}
}

func TestNewSnapshotFromFileHonorsFreshnessThresholds(t *testing.T) {
	tests := []struct {
		name        string
		generatedAt time.Time
		wantStatus  SnapshotState
		wantErr     bool
	}{
		{
			name:        "stale file",
			generatedAt: time.Now().UTC().Add(-2 * time.Hour),
			wantStatus:  SnapshotStale,
		},
		{
			name:        "expired file",
			generatedAt: time.Now().UTC().Add(-25 * time.Hour),
			wantStatus:  SnapshotUnavailable,
			wantErr:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sourceFile := writeTestSnapshotFile(t, t.TempDir(), "source.json", tt.generatedAt, []string{"entry"})
			sm := newTestManager(t, &SourceConfig{
				Name:           "file-freshness",
				SourceType:     "file",
				SourceFormat:   "json",
				SourceFile:     sourceFile,
				StaleAfter:     time.Hour,
				ExpireAfter:    24 * time.Hour,
				RequireInitial: true,
			})

			snap, status, err := sm.newSnapshot(context.Background())
			if (err != nil) != tt.wantErr {
				t.Fatalf("newSnapshot error=%v, wantErr=%t", err, tt.wantErr)
			}
			if status != tt.wantStatus {
				t.Fatalf("status=%s, want %s", status, tt.wantStatus)
			}
			if tt.wantErr && snap != nil {
				t.Fatalf("snapshot=%+v, want nil", snap)
			}
			if !tt.wantErr && (snap == nil || snap.Store == nil) {
				t.Fatalf("snapshot=%+v, want installed store", snap)
			}
		})
	}
}

func TestNewSnapshotFromURLPromotesDownloadedCache(t *testing.T) {
	dir := t.TempDir()
	generatedAt := time.Now().UTC().Add(-time.Minute)
	payload := marshalTestSnapshot(t, generatedAt, []string{"downloaded"})
	sourceURL := "https://example.com/snapshot.json"
	restoreHTTPClient := replaceHTTPClient(func(timeout time.Duration) *http.Client {
		return &http.Client{
			Timeout: timeout,
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodGet {
					t.Errorf("method = %s, want GET", req.Method)
				}
				if req.URL.String() != sourceURL {
					t.Errorf("url = %s, want %s", req.URL.String(), sourceURL)
				}

				return &http.Response{
					StatusCode:    http.StatusOK,
					Status:        "200 OK",
					Body:          io.NopCloser(bytes.NewReader(payload)),
					ContentLength: int64(len(payload)),
					Header:        make(http.Header),
					Request:       req,
				}, nil
			}),
		}
	})
	defer restoreHTTPClient()

	finalFile := filepath.Join(dir, "promoted.json")
	sm := newTestManager(t, &SourceConfig{
		Name:           "url-snapshot",
		SourceType:     "url",
		SourceFormat:   "json",
		SourceFile:     finalFile,
		SourceURLs:     []string{sourceURL},
		RequireInitial: true,
	})

	snap, status, err := sm.newSnapshot(context.Background())
	if err != nil {
		t.Fatalf("newSnapshot returned error: %v", err)
	}
	if status != SnapshotFresh {
		t.Fatalf("status = %s, want %s", status, SnapshotFresh)
	}
	if snap.Source != sourceURL {
		t.Fatalf("Source = %q, want %q", snap.Source, sourceURL)
	}
	if snap.Store == nil || len(snap.Store.Entries) != 1 || snap.Store.Entries[0] != "downloaded" {
		t.Fatalf("Store = %+v, want downloaded entry", snap.Store)
	}

	promoted, err := os.ReadFile(finalFile)
	if err != nil {
		t.Fatalf("failed to read promoted file: %v", err)
	}
	if string(promoted) != string(payload) {
		t.Fatalf("promoted file = %s, want %s", string(promoted), string(payload))
	}

	candidates, err := filepath.Glob(filepath.Join(dir, "url-snapshot.*.json"))
	if err != nil {
		t.Fatalf("failed to glob cache candidates: %v", err)
	}
	if len(candidates) != 0 {
		t.Fatalf("leftover cache candidates = %v, want none", candidates)
	}
}

func TestNewSnapshotFromURLFallsBackToStaleFile(t *testing.T) {
	generatedAt := time.Now().UTC().Add(-time.Minute)
	sourceFile := writeTestSnapshotFile(t, t.TempDir(), "fallback.json", generatedAt, []string{"fallback"})
	restoreHTTPClient := replaceHTTPClient(func(timeout time.Duration) *http.Client {
		return &http.Client{
			Timeout: timeout,
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return nil, errors.New("download failed")
			}),
		}
	})
	defer restoreHTTPClient()

	sm := newTestManager(t, &SourceConfig{
		Name:           "fallback-snapshot",
		SourceType:     "url",
		SourceFormat:   "json",
		SourceFile:     sourceFile,
		SourceURLs:     []string{"https://example.com/snapshot.json"},
		ExpireAfter:    time.Hour,
		RequireInitial: true,
	})

	snap, status, err := sm.newSnapshot(context.Background())
	if err != nil {
		t.Fatalf("newSnapshot returned error: %v", err)
	}
	if status != SnapshotStale {
		t.Fatalf("status = %s, want %s", status, SnapshotStale)
	}
	if snap.Source != sourceFile {
		t.Fatalf("Source = %q, want fallback file %q", snap.Source, sourceFile)
	}
	if snap.Store == nil || len(snap.Store.Entries) != 1 || snap.Store.Entries[0] != "fallback" {
		t.Fatalf("Store = %+v, want fallback entry", snap.Store)
	}
}

func TestNewSnapshotRejectsExpiredFallbackFile(t *testing.T) {
	generatedAt := time.Now().UTC().Add(-2 * time.Hour)
	sourceFile := writeTestSnapshotFile(t, t.TempDir(), "expired.json", generatedAt, []string{"expired"})
	restoreHTTPClient := replaceHTTPClient(func(timeout time.Duration) *http.Client {
		return &http.Client{
			Timeout: timeout,
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return nil, errors.New("download failed")
			}),
		}
	})
	defer restoreHTTPClient()

	sm := newTestManager(t, &SourceConfig{
		Name:                     "expired-snapshot",
		SourceType:               "url",
		SourceFormat:             "json",
		SourceFile:               sourceFile,
		SourceURLs:               []string{"https://example.com/snapshot.json"},
		ExpireAfter:              time.Hour,
		RequireInitial:           true,
		AllowExpiredFileSnapshot: true,
	})

	snap, status, err := sm.newSnapshot(context.Background())
	if err == nil {
		t.Fatal("newSnapshot succeeded, want expired fallback error")
	}
	if snap != nil {
		t.Fatalf("snapshot = %+v, want nil", snap)
	}
	if status != SnapshotUnavailable {
		t.Fatalf("status = %s, want %s", status, SnapshotUnavailable)
	}
}

func TestNewSnapshotRequireInitialFalseReturnsNilOnDecodeFailure(t *testing.T) {
	sourceFile := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(sourceFile, []byte("{"), 0o600); err != nil {
		t.Fatalf("failed to write bad source file: %v", err)
	}
	sm := newTestManager(t, &SourceConfig{
		Name:           "decode-failure",
		SourceType:     "file",
		SourceFormat:   "json",
		SourceFile:     sourceFile,
		RequireInitial: false,
	})

	snap, status, err := sm.newSnapshot(context.Background())
	if err != nil {
		t.Fatalf("newSnapshot returned error: %v", err)
	}
	if snap != nil {
		t.Fatalf("snapshot = %+v, want nil", snap)
	}
	if status != SnapshotUnavailable {
		t.Fatalf("status = %s, want %s", status, SnapshotUnavailable)
	}
}

func TestStatsSnapshot(t *testing.T) {
	generatedAt := time.Now().UTC().Add(-2 * time.Hour)
	sm := newTestManager(t, &SourceConfig{
		Name:         "stats-snapshot",
		SourceType:   "file",
		SourceFormat: "json",
	})

	stats := sm.GetStatsSnapshot()
	if stats.SnapshotName != "stats-snapshot" {
		t.Fatalf("SnapshotName = %q, want stats-snapshot", stats.SnapshotName)
	}
	if stats.SnapshotState != SnapshotUnavailable.String() {
		t.Fatalf("SnapshotState = %q, want %q", stats.SnapshotState, SnapshotUnavailable.String())
	}
	if stats.SnapshotAgeSeconds != 0 {
		t.Fatalf("SnapshotAgeSeconds = %d, want 0 without current snapshot", stats.SnapshotAgeSeconds)
	}

	state := SnapshotFresh
	sm.status.Store(&state)
	sm.current.Store(&Snapshot[testStore]{
		Store:    &testStore{Entries: []string{"one"}},
		LoadedAt: time.Now().UTC(),
		Metadata: &SnapshotMetadata{
			GeneratedAt:  generatedAt,
			EntriesCount: 1,
		},
	})
	sm.recordSnapshotLoadSuccess(time.Now().Add(-1500 * time.Millisecond))

	stats = sm.GetStatsSnapshot()
	if stats.SnapshotState != SnapshotFresh.String() {
		t.Fatalf("SnapshotState = %q, want %q", stats.SnapshotState, SnapshotFresh.String())
	}
	if stats.SnapshotAgeSeconds < int((2*time.Hour - time.Second).Seconds()) {
		t.Fatalf("SnapshotAgeSeconds = %d, want about two hours", stats.SnapshotAgeSeconds)
	}
	if stats.SnapshotRefreshSuccessTotal != 1 {
		t.Fatalf("SnapshotRefreshSuccessTotal = %d, want 1", stats.SnapshotRefreshSuccessTotal)
	}
	if stats.SnapshotSwapsTotal != 1 {
		t.Fatalf("SnapshotSwapsTotal = %d, want 1", stats.SnapshotSwapsTotal)
	}

	raw, err := sm.GetStatsJson()
	if err != nil {
		t.Fatalf("GetStatsJson returned error: %v", err)
	}
	if !strings.Contains(string(raw), `"snapshot_name":"stats-snapshot"`) {
		t.Fatalf("stats json = %s, want snapshot name", string(raw))
	}
}

func TestManagerLoadsInitialSnapshotAndUpdatesStats(t *testing.T) {
	sourceFile := writeTestSnapshotFile(t, t.TempDir(), "manager.json", time.Now().UTC(), []string{"manager"})
	sm := newTestManager(t, &SourceConfig{
		Name:              "manager-snapshot",
		SourceType:        "file",
		SourceFormat:      "json",
		SourceFile:        sourceFile,
		LoadRetryInterval: 25 * time.Millisecond,
		RefreshInterval:   time.Hour,
		StaleAfter:        time.Hour,
		ExpireAfter:       24 * time.Hour,
		RequireInitial:    true,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := sm.Start(ctx); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if err := sm.Start(ctx); err != nil {
		t.Fatalf("second Start returned error: %v", err)
	}

	waitUntil(t, time.Second, func() bool {
		snap, status := sm.Current()
		return status == SnapshotFresh && snap != nil && snap.Store != nil
	})

	stats := sm.GetStatsSnapshot()
	if stats.SnapshotRefreshSuccessTotal != 1 {
		t.Fatalf("SnapshotRefreshSuccessTotal = %d, want 1", stats.SnapshotRefreshSuccessTotal)
	}
	if stats.SnapshotSwapsTotal != 1 {
		t.Fatalf("SnapshotSwapsTotal = %d, want 1", stats.SnapshotSwapsTotal)
	}
}

func TestManagerKeepsAllowedExpiredFileSnapshotAvailable(t *testing.T) {
	sourceFile := writeTestSnapshotFile(t, t.TempDir(), "expired-manager.json", time.Now().UTC().Add(-48*time.Hour), []string{"fixture"})
	sm := newTestManager(t, &SourceConfig{
		Name:                     "expired-file-manager",
		SourceType:               "file",
		SourceFormat:             "json",
		SourceFile:               sourceFile,
		LoadRetryInterval:        10 * time.Millisecond,
		RefreshInterval:          time.Hour,
		StaleAfter:               time.Hour,
		ExpireAfter:              2 * time.Minute,
		RequireInitial:           true,
		AllowExpiredFileSnapshot: true,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := sm.Start(ctx); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	waitUntil(t, time.Second, func() bool {
		return sm.GetStatsSnapshot().SnapshotRefreshSuccessTotal > 0
	})

	// An expired fixture used to start an already-fired expiry timer, causing
	// the manager to discard and reload the same file continuously.
	time.Sleep(50 * time.Millisecond)

	snap, state := sm.Current()
	if snap == nil || snap.Store == nil {
		t.Fatalf("Current() returned snapshot=%+v, state=%s; want loaded snapshot", snap, state)
	}
	if got := sm.GetStatsSnapshot().SnapshotRefreshSuccessTotal; got != 1 {
		t.Fatalf("SnapshotRefreshSuccessTotal = %d, want 1 without an expiry-triggered reload", got)
	}
}

func TestManagerRecordsFreshnessStatFailure(t *testing.T) {
	dir := t.TempDir()
	sourceFile := writeTestSnapshotFile(t, dir, "remove-after-load.json", time.Now().UTC(), []string{"remove-after-load"})
	builder := testSnapshotBuilder{
		afterDecode: func(*testStore) {
			_ = os.Remove(sourceFile)
		},
	}
	sm, err := NewSnapshotManager[testStore](&SourceConfig{
		Name:              "freshness-failure",
		SourceType:        "file",
		SourceFormat:      "json",
		SourceFile:        sourceFile,
		LoadRetryInterval: 50 * time.Millisecond,
		RefreshInterval:   time.Hour,
		StaleAfter:        time.Hour,
		ExpireAfter:       24 * time.Hour,
		RequireInitial:    true,
	}, builder)
	if err != nil {
		t.Fatalf("NewSnapshotManager returned error: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := sm.Start(ctx); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}

	waitUntil(t, time.Second, func() bool {
		stats := sm.GetStatsSnapshot()
		return stats.SnapshotRefreshFailureTotal > 0 && stats.SnapshotState == SnapshotUnavailable.String()
	})
}

func TestDownloadTableFileHonorsMaxResponseBytes(t *testing.T) {
	sourceURL := "https://example.com/limited.json"
	restoreHTTPClient := replaceHTTPClient(func(timeout time.Duration) *http.Client {
		body := []byte("too large")
		return &http.Client{
			Timeout: timeout,
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode:    http.StatusOK,
					Status:        "200 OK",
					Body:          io.NopCloser(bytes.NewReader(body)),
					ContentLength: -1,
					Header:        make(http.Header),
					Request:       req,
				}, nil
			}),
		}
	})
	defer restoreHTTPClient()

	purl, err := url.Parse(sourceURL)
	if err != nil {
		t.Fatalf("failed to parse server URL: %v", err)
	}

	err = downloadTableFile(context.Background(), purl, time.Second, 3, filepath.Join(t.TempDir(), "limited.json"))
	if err == nil {
		t.Fatal("downloadTableFile succeeded, want max response size error")
	}
	if !strings.Contains(err.Error(), "exceeded max size") {
		t.Fatalf("downloadTableFile error = %v, want exceeded max size", err)
	}
}

func newTestManager(t *testing.T, cfg *SourceConfig) *SnapshotManager[testStore] {
	t.Helper()
	sm, err := NewSnapshotManager[testStore](cfg, testSnapshotBuilder{})
	if err != nil {
		t.Fatalf("NewSnapshotManager returned error: %v", err)
	}

	return sm
}

func writeTestSnapshotFile(t *testing.T, dir, name string, generatedAt time.Time, entries []string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, marshalTestSnapshot(t, generatedAt, entries), 0o600); err != nil {
		t.Fatalf("failed to write test snapshot file: %v", err)
	}

	return path
}

func marshalTestSnapshot(t *testing.T, generatedAt time.Time, entries []string) []byte {
	t.Helper()
	data, err := json.Marshal(testStore{
		GeneratedAt: generatedAt.UTC().Format(time.RFC3339Nano),
		Entries:     entries,
	})
	if err != nil {
		t.Fatalf("failed to marshal test snapshot: %v", err)
	}

	return data
}

func replaceHTTPClient(fn func(timeout time.Duration) *http.Client) func() {
	previous := newHTTPClient
	newHTTPClient = fn

	return func() {
		newHTTPClient = previous
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func waitUntil(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}

	t.Fatalf("condition was not met within %s", timeout)
}

func TestMakeBeforeExpireLead(t *testing.T) {
	tests := []struct {
		name        string
		expireAfter time.Duration
		want        time.Duration
	}{
		{"default 24h is capped", 24 * time.Hour, 3 * time.Minute},
		{"cap boundary", 30 * time.Minute, 3 * time.Minute},
		{"10 minutes scales to 1 minute", 10 * time.Minute, time.Minute},
		{"min lead boundary", 100 * time.Second, 10 * time.Second},
		{"below min lead is disabled", 99 * time.Second, 0},
		{"zero is disabled", 0, 0},
		{"negative is disabled", -time.Hour, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := makeBeforeExpireLead(tt.expireAfter); got != tt.want {
				t.Fatalf("makeBeforeExpireLead(%s) = %s, want %s", tt.expireAfter, got, tt.want)
			}
		})
	}
}

func TestResetMakeBeforeExpireTimer(t *testing.T) {
	t.Run("arms the timer lead before expiry", func(t *testing.T) {
		timer := time.NewTimer(time.Hour)
		defer timer.Stop()
		// ExpireAfter of 100s gives a 10s lead, so the timer is due 50ms from now.
		freshness := time.Now().Add(-90*time.Second + 50*time.Millisecond)
		resetMakeBeforeExpireTimer(timer, freshness, 100*time.Second)

		select {
		case <-timer.C:
		case <-time.After(2 * time.Second):
			t.Fatal("timer did not fire")
		}
	})

	t.Run("re-arms a timer that already fired", func(t *testing.T) {
		timer := time.NewTimer(time.Millisecond)
		<-timer.C
		resetMakeBeforeExpireTimer(timer, time.Now().Add(-90*time.Second+50*time.Millisecond), 100*time.Second)

		select {
		case <-timer.C:
		case <-time.After(2 * time.Second):
			t.Fatal("re-armed timer did not fire")
		}
	})

	t.Run("fires immediately when the lead point is already past", func(t *testing.T) {
		timer := time.NewTimer(time.Hour)
		defer timer.Stop()
		resetMakeBeforeExpireTimer(timer, time.Now().Add(-time.Hour), 100*time.Second)

		select {
		case <-timer.C:
		case <-time.After(2 * time.Second):
			t.Fatal("timer did not fire")
		}
	})

	t.Run("stops the timer and drains a pending tick when disabled", func(t *testing.T) {
		timer := time.NewTimer(time.Millisecond)
		time.Sleep(20 * time.Millisecond)
		// ExpireAfter of 1s gives a lead below the minimum, which disables the step.
		resetMakeBeforeExpireTimer(timer, time.Now(), time.Second)

		select {
		case <-timer.C:
			t.Fatal("disabled timer fired")
		case <-time.After(50 * time.Millisecond):
		}
	})
}

// scriptedBuilder numbers Decode calls and lets a test change or fail a specific call.
type scriptedBuilder struct {
	calls  atomic.Int32
	script func(call int, store *testStore) error
}

func (b *scriptedBuilder) Decode(ctx context.Context, r io.Reader) (*testStore, SnapshotMetadata, error) {
	call := int(b.calls.Add(1))
	var store testStore
	if err := json.NewDecoder(r).Decode(&store); err != nil {
		return nil, SnapshotMetadata{}, err
	}
	if b.script != nil {
		if err := b.script(call, &store); err != nil {
			return nil, SnapshotMetadata{}, err
		}
	}
	generatedAt, err := time.Parse(time.RFC3339Nano, store.GeneratedAt)
	if err != nil {
		return nil, SnapshotMetadata{}, err
	}

	return &store, SnapshotMetadata{GeneratedAt: generatedAt, EntriesCount: len(store.Entries)}, nil
}

func (b *scriptedBuilder) Check(ctx context.Context, store *testStore) error {
	return testSnapshotBuilder{}.Check(ctx, store)
}

// freshCandidate makes every Decode after the initial load return a newly generated table.
func freshCandidate(entry string) func(int, *testStore) error {
	return func(call int, store *testStore) error {
		if call >= 2 {
			store.GeneratedAt = time.Now().UTC().Format(time.RFC3339Nano)
			store.Entries = []string{entry}
		}
		return nil
	}
}

// startMakeBeforeExpireManager starts a manager with a 100s ExpireAfter (10s make-before-expire lead)
// whose initial snapshot is generated expireIn short of its expiry.
func startMakeBeforeExpireManager(t *testing.T, expireIn, refreshInterval time.Duration, builder *scriptedBuilder) *SnapshotManager[testStore] {
	t.Helper()
	const expireAfter = 100 * time.Second
	sourceFile := writeTestSnapshotFile(t, t.TempDir(), "make-before-expire.json", time.Now().UTC().Add(-(expireAfter - expireIn)), []string{"initial"})
	sm, err := NewSnapshotManager[testStore](&SourceConfig{
		Name:              "make-before-expire",
		SourceType:        "file",
		SourceFormat:      "json",
		SourceFile:        sourceFile,
		LoadRetryInterval: 10 * time.Millisecond,
		RefreshInterval:   refreshInterval,
		StaleAfter:        50 * time.Second,
		ExpireAfter:       expireAfter,
		RequireInitial:    true,
	}, builder)
	if err != nil {
		t.Fatalf("NewSnapshotManager returned error: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := sm.Start(ctx); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}

	return sm
}

func currentEntry(sm *SnapshotManager[testStore]) string {
	snap, _ := sm.Current()
	if snap == nil || snap.Store == nil || len(snap.Store.Entries) == 0 {
		return ""
	}

	return snap.Store.Entries[0]
}

func TestManagerInstallsCandidateAtExpiry(t *testing.T) {
	builder := &scriptedBuilder{script: freshCandidate("candidate")}
	sm := startMakeBeforeExpireManager(t, 600*time.Millisecond, time.Hour, builder)

	waitUntil(t, 3*time.Second, func() bool { return currentEntry(sm) == "candidate" })

	stats := sm.GetStatsSnapshot()
	if stats.SnapshotExpiresTotal != 0 {
		t.Fatalf("SnapshotExpiresTotal = %d, want 0 when a candidate replaces the expiring snapshot", stats.SnapshotExpiresTotal)
	}
	if stats.SnapshotCandidatesBuildSuccessTotal != 1 {
		t.Fatalf("SnapshotCandidatesBuildSuccessTotal = %d, want 1", stats.SnapshotCandidatesBuildSuccessTotal)
	}
	if _, state := sm.Current(); state == SnapshotExpired || state == SnapshotUnavailable {
		t.Fatalf("state = %s, want a usable state", state)
	}
	if got := builder.calls.Load(); got != 2 {
		t.Fatalf("Decode calls = %d, want 2 (initial load and one candidate)", got)
	}
}

func TestManagerRejectsCandidateThatIsNotNewer(t *testing.T) {
	// The source never publishes a newer table, so the candidate has the same
	// generation time and is already expired when the expiry timer fires.
	builder := &scriptedBuilder{}
	sm := startMakeBeforeExpireManager(t, 600*time.Millisecond, time.Hour, builder)

	waitUntil(t, 3*time.Second, func() bool { return sm.GetStatsSnapshot().SnapshotExpiresTotal == 1 })

	if _, state := sm.Current(); state != SnapshotExpired {
		t.Fatalf("state = %s, want %s", state, SnapshotExpired)
	}
	if got := sm.GetStatsSnapshot().SnapshotCandidatesBuildSuccessTotal; got != 1 {
		t.Fatalf("SnapshotCandidatesBuildSuccessTotal = %d, want 1", got)
	}
}

func TestManagerRefreshTickInstallsCandidateNearExpiry(t *testing.T) {
	builder := &scriptedBuilder{script: func(call int, store *testStore) error {
		if call == 2 {
			return freshCandidate("candidate")(call, store)
		}
		return freshCandidate("refreshed")(call, store)
	}}
	// Expiry is 5s away, so only the refresh tick can explain a swap this early.
	sm := startMakeBeforeExpireManager(t, 5*time.Second, 100*time.Millisecond, builder)

	waitUntil(t, 2*time.Second, func() bool { return currentEntry(sm) == "candidate" })

	if got := sm.GetStatsSnapshot().SnapshotExpiresTotal; got != 0 {
		t.Fatalf("SnapshotExpiresTotal = %d, want 0", got)
	}
	// The next tick is no longer close to expiry and takes the normal refresh path.
	waitUntil(t, 2*time.Second, func() bool { return currentEntry(sm) == "refreshed" })
	if got := sm.GetStatsSnapshot().SnapshotCandidatesBuildSuccessTotal; got != 1 {
		t.Fatalf("SnapshotCandidatesBuildSuccessTotal = %d, want 1: the timer must not rebuild a candidate after the install", got)
	}
}

func TestManagerRefreshTickFetchesWhenCandidateBuildFailed(t *testing.T) {
	builder := &scriptedBuilder{script: func(call int, store *testStore) error {
		if call == 2 {
			return errors.New("candidate build failed")
		}
		return freshCandidate("refreshed")(call, store)
	}}
	sm := startMakeBeforeExpireManager(t, 5*time.Second, 100*time.Millisecond, builder)

	waitUntil(t, 2*time.Second, func() bool { return currentEntry(sm) == "refreshed" })

	stats := sm.GetStatsSnapshot()
	if stats.SnapshotCandidatesBuildFailureTotal != 1 {
		t.Fatalf("SnapshotCandidatesBuildFailureTotal = %d, want 1", stats.SnapshotCandidatesBuildFailureTotal)
	}
	if stats.SnapshotExpiresTotal != 0 {
		t.Fatalf("SnapshotExpiresTotal = %d, want 0", stats.SnapshotExpiresTotal)
	}
}

func TestManagerSkipsCandidateBuildWhenLeadIsDisabled(t *testing.T) {
	sourceFile := writeTestSnapshotFile(t, t.TempDir(), "short-expiry.json", time.Now().UTC(), []string{"short"})
	sm := newTestManager(t, &SourceConfig{
		Name:              "short-expiry",
		SourceType:        "file",
		SourceFormat:      "json",
		SourceFile:        sourceFile,
		LoadRetryInterval: 10 * time.Millisecond,
		RefreshInterval:   time.Hour,
		StaleAfter:        200 * time.Millisecond,
		ExpireAfter:       500 * time.Millisecond,
		RequireInitial:    true,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := sm.Start(ctx); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}

	waitUntil(t, 3*time.Second, func() bool { return sm.GetStatsSnapshot().SnapshotExpiresTotal >= 1 })

	stats := sm.GetStatsSnapshot()
	if stats.SnapshotCandidatesBuildSuccessTotal != 0 || stats.SnapshotCandidatesBuildFailureTotal != 0 {
		t.Fatalf("candidate builds = %d success, %d failure; want none when the lead is disabled",
			stats.SnapshotCandidatesBuildSuccessTotal, stats.SnapshotCandidatesBuildFailureTotal)
	}
}
