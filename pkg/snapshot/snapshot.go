package snapshot

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/golang/glog"
)

type SourceConfig struct {
	Name                     string
	SourceType               string
	SourceFormat             string
	SourceFile               string
	SourceURLs               []string
	LoadRetryInterval        time.Duration
	RefreshInterval          time.Duration
	FetchTimeout             time.Duration
	MaxResponseBytes         int64
	StaleAfter               time.Duration
	ExpireAfter              time.Duration
	RequireInitial           bool
	parsedURLs               []*url.URL
	AllowExpiredFileSnapshot bool
}

func (sc *SourceConfig) GetName() string {
	return sc.Name
}

type SnapshotState int

const (
	SnapshotFresh SnapshotState = iota + 1
	SnapshotStale
	SnapshotExpired
	SnapshotUnavailable
)

func (s SnapshotState) String() string {
	switch s {
	case SnapshotFresh:
		return "fresh"
	case SnapshotStale:
		return "stale"
	case SnapshotExpired:
		return "expired"
	case SnapshotUnavailable:
		return "unavailable"
	default:
		return "unknown"
	}
}

type SnapshotMetadata struct {
	GeneratedAt   time.Time
	BuildDuration time.Duration
	EntriesCount  int
}

type Snapshot[T any] struct {
	ID           string
	Store        *T
	LoadedAt     time.Time
	EntriesCount int
	Source       string
	Metadata     *SnapshotMetadata
}

type SnapshotBuilder[T any] interface {
	Decode(ctx context.Context, r io.Reader) (*T, SnapshotMetadata, error)
	Check(ctx context.Context, store *T) error
}

type SnapshotManager[T any] struct {
	cfg                                        *SourceConfig
	builder                                    SnapshotBuilder[T]
	current                                    atomic.Pointer[Snapshot[T]]
	status                                     atomic.Pointer[SnapshotState]
	started                                    atomic.Bool
	snapshotSwapsTotal                         atomic.Int64
	snapshotRefreshSuccessTotal                atomic.Int64
	snapshotRefreshFailureTotal                atomic.Int64
	snapshotRefreshDurationSeconds             atomic.Int64
	snapshotRefreshLastSuccessTimestampSeconds atomic.Int64
	snapshotExpiresTotal                       atomic.Int64
	snapshotCandidatesBuildSuccessTotal        atomic.Int64
	snapshotCandidatesBuildFailureTotal        atomic.Int64
}

type SnapshotStats struct {
	SnapshotName                               string `json:"snapshot_name"`
	SnapshotState                              string `json:"snapshot_state"`
	SnapshotSwapsTotal                         int    `json:"snapshot_swaps_total"`
	SnapshotAgeSeconds                         int    `json:"snapshot_age_seconds"`
	SnapshotRefreshSuccessTotal                int    `json:"snapshot_refresh_success_total"`
	SnapshotRefreshFailureTotal                int    `json:"snapshot_refresh_failure_total"`
	SnapshotRefreshDurationSeconds             int    `json:"snapshot_refresh_duration_seconds"`
	SnapshotRefreshLastSuccessTimestampSeconds int    `json:"snapshot_refresh_last_success_timestamp_seconds"`
	SnapshotExpiresTotal                       int    `json:"snapshot_expires_total"`
	SnapshotCandidatesBuildSuccessTotal        int    `json:"snapshot_candidates_build_success_total"`
	SnapshotCandidatesBuildFailureTotal        int    `json:"snapshot_candidates_build_failure_total"`
}

func (sm *SnapshotManager[T]) GetStatsSnapshot() SnapshotStats {
	if sm == nil {
		return SnapshotStats{}
	}
	ageSec := 0
	if sm.current.Load() != nil {
		age := time.Since(effectiveSnapshotFreshnessTime(sm.current.Load(), time.Now()))
		ageSec = int(age.Seconds())
	}
	stats := SnapshotStats{
		SnapshotName:                               sm.cfg.GetName(),
		SnapshotState:                              sm.getSnapshotStatus().String(),
		SnapshotSwapsTotal:                         int(sm.snapshotSwapsTotal.Load()),
		SnapshotAgeSeconds:                         ageSec,
		SnapshotRefreshSuccessTotal:                int(sm.snapshotRefreshSuccessTotal.Load()),
		SnapshotRefreshFailureTotal:                int(sm.snapshotRefreshFailureTotal.Load()),
		SnapshotRefreshDurationSeconds:             int(sm.snapshotRefreshDurationSeconds.Load()),
		SnapshotRefreshLastSuccessTimestampSeconds: int(sm.snapshotRefreshLastSuccessTimestampSeconds.Load()),
		SnapshotExpiresTotal:                       int(sm.snapshotExpiresTotal.Load()),
		SnapshotCandidatesBuildSuccessTotal:        int(sm.snapshotCandidatesBuildSuccessTotal.Load()),
		SnapshotCandidatesBuildFailureTotal:        int(sm.snapshotCandidatesBuildFailureTotal.Load()),
	}
	return stats
}

func (sm *SnapshotManager[T]) GetStatsJson() ([]byte, error) {
	stats := sm.GetStatsSnapshot()
	return json.Marshal(stats)
}

func NewSnapshotManager[T any](cfg *SourceConfig, builder SnapshotBuilder[T]) (*SnapshotManager[T], error) {
	if cfg == nil {
		return nil, fmt.Errorf("snapshot config is nil")
	}
	if builder == nil {
		return nil, fmt.Errorf("snapshot builder is nil")
	}
	localConfig := *cfg
	if localConfig.Name == "" {
		localConfig.Name = "snapshot_" + fmt.Sprintf("%d", time.Now().UnixMilli())
	}
	if localConfig.SourceFile == "" {
		localConfig.SourceFile = localConfig.GetName() + ".json"
	}
	localConfig.SourceURLs = append([]string(nil), cfg.SourceURLs...)
	if localConfig.LoadRetryInterval <= 0 {
		localConfig.LoadRetryInterval = 1 * time.Minute
	}
	if localConfig.RefreshInterval <= 0 {
		localConfig.RefreshInterval = 15 * time.Minute
	}
	if localConfig.StaleAfter <= 0 {
		localConfig.StaleAfter = 1 * time.Hour
	}
	if localConfig.ExpireAfter <= 0 {
		localConfig.ExpireAfter = 24 * time.Hour
	}
	if localConfig.FetchTimeout <= 0 {
		localConfig.FetchTimeout = 120 * time.Second
	}
	if localConfig.MaxResponseBytes <= 0 {
		localConfig.MaxResponseBytes = 256 * 1024 * 1024
	}
	sType := strings.ToLower(strings.TrimSpace(localConfig.SourceType))
	localConfig.SourceType = sType
	sFormat := strings.ToLower(strings.TrimSpace(localConfig.SourceFormat))
	localConfig.SourceFormat = sFormat
	if sType == "" || sFormat == "" {
		return nil, fmt.Errorf("snapshot config is invalid: source type or format is empty")
	}
	switch sType {
	case "file":
		glog.Warningf("source type \"file\" should be used only for testing/demo, please use \"url\" instead for production environment")
	case "url":
		if len(localConfig.SourceURLs) == 0 {
			return nil, fmt.Errorf("%w: no %s URLs provided for source type \"url\"", SnapshotErrInvalidSourceType, localConfig.GetName())
		}
		parsedURLs, err := parseURLs(localConfig.SourceURLs)
		if err != nil {
			return nil, fmt.Errorf("failed to parse source URLs: %w", err)
		}
		if len(parsedURLs) == 0 {
			return nil, fmt.Errorf("%w: no valid %s URLs provided for source type \"url\"", SnapshotErrInvalidSourceType, localConfig.GetName())
		}
		localConfig.parsedURLs = parsedURLs
	default:
		return nil, fmt.Errorf("%w: %s", SnapshotErrInvalidSourceType, sType)
	}
	switch strings.ToLower(sFormat) {
	case "json":
	default:
		return nil, fmt.Errorf("%w: %s", SnapshotErrInvalidSourceFormat, sFormat)
	}
	status := SnapshotUnavailable
	snap := &SnapshotManager[T]{
		cfg:     &localConfig,
		builder: builder,
		status:  atomic.Pointer[SnapshotState]{},
	}
	snap.status.Store(&status)

	return snap, nil
}

func (sm *SnapshotManager[T]) getSnapshotStatus() SnapshotState {
	status := sm.status.Load()
	if status == nil {
		return SnapshotUnavailable
	}
	return *status
}

func (sm *SnapshotManager[T]) Start(ctx context.Context) error {
	if sm == nil {
		return fmt.Errorf("snapshot manager is nil")
	}
	if ctx == nil {
		return fmt.Errorf("context is nil")
	}
	if sm.started.CompareAndSwap(false, true) {
		go sm.manager(ctx)
	} else {
		glog.Warningf("%s snapshot manager is already started", sm.cfg.GetName())
	}

	return nil
}

func (sm *SnapshotManager[T]) Current() (*Snapshot[T], SnapshotState) {
	snapshot := sm.current.Load()
	status := sm.status.Load()
	if status == nil {
		return snapshot, SnapshotUnavailable
	}
	return snapshot, *status
}

func (sm *SnapshotManager[T]) manager(ctx context.Context) {
	if sm == nil || sm.cfg == nil {
		glog.Errorf("snapshot manager or snapshot config is nil, cannot start manager")
		return
	}
	if glog.V(5) {
		glog.Infof("%s snapshot manager running: source_type=%s source_file=%s refresh_interval=%s load_retry_interval=%s stale_after=%s expire_after=%s", sm.cfg.GetName(),
			sm.cfg.SourceType, sm.cfg.SourceFile, sm.cfg.RefreshInterval, sm.cfg.LoadRetryInterval, sm.cfg.StaleAfter, sm.cfg.ExpireAfter)
	}
	var candidateSnapshot *Snapshot[T]
	var candidateStatus SnapshotState
	var candidateRefreshStarted time.Time
start:
	// Main life cycle loop of the validator manager. It is responsible for loading and refreshing the snapshot of the validator.
	for {
		candidateSnapshot = nil
		candidateStatus = SnapshotUnavailable
		// If the snapshot initially has not been loaded, we need to load it first
		if sm.current.Load() == nil || sm.current.Load().Store == nil {
			if glog.V(5) {
				glog.Infof("%s snapshot unavailable, entering initial load loop", sm.cfg.GetName())
			}
			// Snapshot load loop
			loadRetryTimer := time.NewTimer(1 * time.Millisecond)
			for {
				select {
				case <-loadRetryTimer.C:
					loadRetryTimer.Stop()
					// snapshot is not loaded, need to initiate the loading process
					if glog.V(5) {
						glog.Infof("%s manager attempting snapshot load", sm.cfg.GetName())
					}
					loadStarted := time.Now()
					newSnapshot, status, err := sm.newSnapshot(ctx)
					if err != nil {
						// log the error and retry after a delay
						glog.Errorf("%s failed to create new snapshot: %v", sm.cfg.GetName(), err)
						sm.snapshotRefreshFailureTotal.Add(1)
						if glog.V(5) {
							glog.Infof("%s manager will retry snapshot load after %s", sm.cfg.GetName(), sm.cfg.LoadRetryInterval)
						}
						loadRetryTimer = time.NewTimer(sm.cfg.LoadRetryInterval)
					} else {
						if newSnapshot != nil {
							sm.current.Store(newSnapshot)
							sm.status.Store(&status)
							sm.recordSnapshotLoadSuccess(loadStarted)
							if glog.V(5) {
								glog.Infof("%s manager loaded snapshot: status=%s entries=%d source_file=%s", sm.cfg.GetName(),
									sm.getSnapshotStatus().String(), newSnapshot.EntriesCount, sm.cfg.SourceFile)
							}
							continue start
						} else {
							// Table is nil, retry after a delay
							glog.Errorf("%s snapshot table is nil, retrying to load after %v\n", sm.cfg.GetName(), sm.cfg.LoadRetryInterval)
							sm.snapshotRefreshFailureTotal.Add(1)
							if glog.V(5) {
								glog.Infof("%s manager snapshot load produced no table, retry_after=%s", sm.cfg.GetName(), sm.cfg.LoadRetryInterval)
							}
							loadRetryTimer = time.NewTimer(sm.cfg.LoadRetryInterval)
						}
					}
				case <-ctx.Done():
					if glog.V(5) {
						glog.Infof("%s manager stopping during initial load loop: %v", sm.cfg.GetName(), ctx.Err())
					}
					return
				}
			}
		} else {
			// Managing the current snapshot life cycle, including refresh, stale, and expire timers
			snapshotGenTime, err := sm.snapshotFreshnessTime(sm.current.Load())
			if err != nil {
				sm.snapshotRefreshFailureTotal.Add(1)
				glog.Errorf("%s failed to stat source file %s: %v", sm.cfg.GetName(), sm.cfg.SourceFile, err)
				sm.markSnapshotUnavailable()
				continue start
			}
			if sm.cfg.AllowExpiredFileSnapshot && sm.cfg.SourceType == "file" {
				glog.Warningf("%s source %s is using an expired file snapshot", sm.cfg.GetName(), sm.cfg.SourceFile)
				snapshotGenTime = time.Now().UTC()
			}
			refreshTimer := time.NewTimer(sm.cfg.RefreshInterval)
			staleTimer := time.NewTimer(snapshotTimerDuration(snapshotGenTime, sm.cfg.StaleAfter))
			expireTimer := time.NewTimer(snapshotTimerDuration(snapshotGenTime, sm.cfg.ExpireAfter))
			beforeExpireLead := makeBeforeExpireLead(sm.cfg.ExpireAfter)
			makeBeforeExpireTimer := time.NewTimer(time.Hour)
			resetMakeBeforeExpireTimer(makeBeforeExpireTimer, snapshotGenTime, sm.cfg.ExpireAfter)
			if glog.V(5) {
				glog.Infof("%s manager entering refresh loop: source_file=%s freshness_time=%s refresh_interval=%s stale_after=%s expire_after=%s",
					sm.cfg.GetName(), sm.cfg.SourceFile, snapshotGenTime.UTC().Format(time.RFC3339), sm.cfg.RefreshInterval, sm.cfg.StaleAfter, sm.cfg.ExpireAfter)
			}
			for {
				select {
				case <-makeBeforeExpireTimer.C:
					makeBeforeExpireTimer.Stop()
					if glog.V(5) {
						glog.Infof("%s snapshot will expire soon: source_file=%s expire_after=%s", sm.cfg.GetName(), sm.cfg.SourceFile, sm.cfg.ExpireAfter)
					}
					candidateRefreshStarted = time.Now()
					candidateSnapshot, candidateStatus, err = sm.newSnapshot(ctx)
					if err != nil {
						sm.snapshotCandidatesBuildFailureTotal.Add(1)
						glog.Errorf("%s failed to build candidate snapshot: %v before it expires\n", sm.cfg.GetName(), err)
					} else {
						sm.snapshotCandidatesBuildSuccessTotal.Add(1)
					}
				case <-expireTimer.C:
					// Snapshot has expired, checking if a candidate snapshot is available before marking it as expired
					if candidateSnapshot != nil {
						candidateSnapshotGenTime, err := sm.snapshotFreshnessTime(candidateSnapshot)
						if err == nil {
							if sm.cfg.AllowExpiredFileSnapshot && sm.cfg.SourceType == "file" {
								glog.Warningf("%s source %s is using an expired file snapshot", sm.cfg.GetName(), sm.cfg.SourceFile)
								candidateSnapshotGenTime = time.Now().UTC()
							}
							if time.Now().Before(candidateSnapshotGenTime.Add(sm.cfg.ExpireAfter)) {
								sm.current.Store(candidateSnapshot)
								installedStatus := candidateStatus
								sm.status.Store(&installedStatus)
								sm.recordSnapshotLoadSuccess(candidateRefreshStarted)
								resetTimer(staleTimer, snapshotTimerDuration(candidateSnapshotGenTime, sm.cfg.StaleAfter))
								resetTimer(expireTimer, snapshotTimerDuration(candidateSnapshotGenTime, sm.cfg.ExpireAfter))
								if candidateSnapshotGenTime.After(snapshotGenTime) {
									resetMakeBeforeExpireTimer(makeBeforeExpireTimer, candidateSnapshotGenTime, sm.cfg.ExpireAfter)
								}
								if glog.V(5) {
									glog.Infof("%s manager refreshed snapshot: status=%s entries=%d source_file=%s", sm.cfg.GetName(),
										sm.getSnapshotStatus().String(), candidateSnapshot.EntriesCount, sm.cfg.SourceFile)
								}
								candidateSnapshot = nil
								candidateStatus = SnapshotUnavailable
								snapshotGenTime = candidateSnapshotGenTime
								continue
							}
						}
					}
					candidateSnapshot = nil
					candidateStatus = SnapshotUnavailable
					sm.snapshotExpiresTotal.Add(1)
					expireTimer.Stop()
					refreshTimer.Stop()
					staleTimer.Stop()
					state := SnapshotExpired
					sm.current.Store(nil)
					sm.status.Store(&state)
					if glog.V(5) {
						glog.Infof("%s snapshot expired: source_file=%s expire_after=%s", sm.cfg.GetName(), sm.cfg.SourceFile, sm.cfg.ExpireAfter)
					}
					continue start
				case <-staleTimer.C:
					state := SnapshotStale
					sm.status.Store(&state)
					if glog.V(5) {
						glog.Infof("%s snapshot marked stale: stale_after=%s", sm.cfg.GetName(), sm.cfg.StaleAfter)
					}
					resetTimer(staleTimer, sm.cfg.StaleAfter)
				case <-refreshTimer.C:
					// Refresh the snapshot
					// If successful, reset the refresh timer; if failed, log the error and retry after a delay
					if glog.V(5) {
						glog.Infof("%s manager refreshing snapshot", sm.cfg.GetName())
					}
					refreshStarted := time.Now()
					// Check if refresh timer was triggered within the make-before-expire lead of the expiry time
					if beforeExpireLead > 0 && snapshotGenTime.Add(sm.cfg.ExpireAfter-beforeExpireLead).Before(time.Now()) {
						glog.Warningf("%s refresh timer triggered close to expiry time", sm.cfg.GetName())
						if candidateSnapshot != nil {
							// Using candidate snapshot as it is already available and may still be valid
							candidateSnapshotGenTime, err := sm.snapshotFreshnessTime(candidateSnapshot)
							if err == nil {
								if sm.cfg.AllowExpiredFileSnapshot && sm.cfg.SourceType == "file" {
									glog.Warningf("%s source %s is using an expired file snapshot", sm.cfg.GetName(), sm.cfg.SourceFile)
									candidateSnapshotGenTime = time.Now().UTC()
								}
								if time.Now().Before(candidateSnapshotGenTime.Add(sm.cfg.ExpireAfter)) {
									sm.current.Store(candidateSnapshot)
									installedStatus := candidateStatus
									sm.status.Store(&installedStatus)
									sm.recordSnapshotLoadSuccess(candidateRefreshStarted)
									resetTimer(staleTimer, snapshotTimerDuration(candidateSnapshotGenTime, sm.cfg.StaleAfter))
									resetTimer(expireTimer, snapshotTimerDuration(candidateSnapshotGenTime, sm.cfg.ExpireAfter))
									if candidateSnapshotGenTime.After(snapshotGenTime) {
										resetMakeBeforeExpireTimer(makeBeforeExpireTimer, candidateSnapshotGenTime, sm.cfg.ExpireAfter)
									}
									if glog.V(5) {
										glog.Infof("%s manager refreshed snapshot: status=%s entries=%d source_file=%s", sm.cfg.GetName(),
											sm.getSnapshotStatus().String(), candidateSnapshot.EntriesCount, sm.cfg.SourceFile)
									}
									candidateSnapshot = nil
									candidateStatus = SnapshotUnavailable
									snapshotGenTime = candidateSnapshotGenTime
									refreshTimer = time.NewTimer(sm.cfg.RefreshInterval)
									continue
								}
							}
						}
						// No candidate snapshot available, mark the snapshot as stale
						candidateSnapshot = nil
						candidateStatus = SnapshotUnavailable
						state := SnapshotStale
						sm.status.Store(&state)
					}
					// Normal refresh or if loading candiate snapshot did not succeed
					newSnapshot, status, err := sm.newSnapshot(ctx)
					if err != nil {
						sm.snapshotRefreshFailureTotal.Add(1)
						// log the error and retry after a delay
						glog.Errorf("%s failed to refresh snapshot: %v, using stale snapshot\n", sm.cfg.GetName(), err)
					} else {
						if newSnapshot != nil {
							newSnapshotGenTime, err := sm.snapshotFreshnessTime(newSnapshot)
							if err != nil {
								sm.snapshotRefreshFailureTotal.Add(1)
								refreshTimer.Stop()
								staleTimer.Stop()
								expireTimer.Stop()
								glog.Errorf("%s failed to stat source file %s: %v", sm.cfg.GetName(), sm.cfg.SourceFile, err)
								sm.markSnapshotUnavailable()
								continue start
							}
							if sm.cfg.AllowExpiredFileSnapshot && sm.cfg.SourceType == "file" {
								glog.Warningf("%s source %s is using an expired file snapshot", sm.cfg.GetName(), sm.cfg.SourceFile)
								newSnapshotGenTime = time.Now().UTC()
							}
							sm.current.Store(newSnapshot)
							sm.status.Store(&status)
							sm.recordSnapshotLoadSuccess(refreshStarted)
							resetTimer(staleTimer, snapshotTimerDuration(newSnapshotGenTime, sm.cfg.StaleAfter))
							resetTimer(expireTimer, snapshotTimerDuration(newSnapshotGenTime, sm.cfg.ExpireAfter))
							if newSnapshotGenTime.After(snapshotGenTime) {
								resetMakeBeforeExpireTimer(makeBeforeExpireTimer, newSnapshotGenTime, sm.cfg.ExpireAfter)
							}
							snapshotGenTime = newSnapshotGenTime
							candidateSnapshot = nil
							candidateStatus = SnapshotUnavailable
							if glog.V(5) {
								glog.Infof("%s manager refreshed snapshot: status=%s entries=%d source_file=%s", sm.cfg.GetName(),
									sm.getSnapshotStatus().String(), newSnapshot.EntriesCount, sm.cfg.SourceFile)
							}
						} else {
							sm.snapshotRefreshFailureTotal.Add(1)
						}
					}
					refreshTimer = time.NewTimer(sm.cfg.RefreshInterval)
				case <-ctx.Done():
					refreshTimer.Stop()
					staleTimer.Stop()
					expireTimer.Stop()
					if glog.V(5) {
						glog.Infof("%s manager stopping during refresh loop: %v", sm.cfg.GetName(), ctx.Err())
					}
					return
				}
			}
		}
	}
}

func (sm *SnapshotManager[T]) newSnapshot(ctx context.Context) (*Snapshot[T], SnapshotState, error) {
	snap := &Snapshot[T]{}
	status := SnapshotUnavailable
	snap.Store = nil
	snap.Metadata = nil
	snap.EntriesCount = 0

	if sm.cfg == nil {
		return nil, SnapshotUnavailable, fmt.Errorf("snapshot config is nil")
	}
	sType := strings.ToLower(strings.TrimSpace(sm.cfg.SourceType))
	sFormat := strings.ToLower(strings.TrimSpace(sm.cfg.SourceFormat))
	if sType == "" || sFormat == "" {
		return nil, SnapshotUnavailable, fmt.Errorf("snapshot config is invalid: source type or format is empty")
	}

	switch sType {
	case "file":
		glog.Warningf("source type \"file\" should be used only for testing/demo, please use \"url\" instead for production environment")
	case "url":
	default:
		return nil, SnapshotUnavailable, fmt.Errorf("%w: %s", SnapshotErrInvalidSourceType, sType)
	}

	switch strings.ToLower(sFormat) {
	case "json":
	default:
		return nil, SnapshotUnavailable, fmt.Errorf("%w: %s", SnapshotErrInvalidSourceFormat, sFormat)
	}
	sFile := sm.cfg.SourceFile
	if glog.V(5) {
		glog.Infof("creating %s: source_type=%s source_format=%s source_file=%s source_urls=%v require_initial=%t load_retry_interval=%s refresh_interval=%s fetch_timeout=%s max_response_bytes=%d stale_after=%s expire_after=%s",
			sm.cfg.GetName(), sType, sFormat, sFile, sm.cfg.SourceURLs, sm.cfg.RequireInitial, sm.cfg.LoadRetryInterval, sm.cfg.RefreshInterval, sm.cfg.FetchTimeout,
			sm.cfg.MaxResponseBytes, sm.cfg.StaleAfter, sm.cfg.ExpireAfter)
	}

	candidateNeedsCleanup := false
	newCacheFile := ""
	defer func() {
		if candidateNeedsCleanup {
			_ = os.Remove(newCacheFile)
		}
	}()

	var store *T
	var err error
	snapshotSrc := ""
	var indx int
	oldSnapshot := false
	var tableReader io.ReadCloser
	switch sType {
	case "file":
		if glog.V(5) {
			glog.Infof("loading %s table from file: file=%s", sm.cfg.GetName(), sFile)
		}
		tableReader, err = sm.loadTableFromFile(sFile)
		if err != nil {
			glog.Errorf("failed to load %s table from file %s: %v", sm.cfg.GetName(), sFile, err)
			if !sm.cfg.RequireInitial {
				return nil, SnapshotUnavailable, nil
			}
			return nil, SnapshotUnavailable, fmt.Errorf("failed to load %s table from file %s: %v", sm.cfg.GetName(), sFile, err)
		}
		if glog.V(5) {
			glog.Infof("loaded %s table from file: file=%s", sm.cfg.GetName(), sFile)
		}
		snapshotSrc = sFile
	case "url":
		if len(sm.cfg.parsedURLs) == 0 {
			return nil, SnapshotUnavailable, fmt.Errorf("%w: no %s URLs provided for source type \"url\"", SnapshotErrInvalidSourceType, sm.cfg.GetName())
		}
		parsedURLs := sm.cfg.parsedURLs
		newCacheFile = filepath.Join(filepath.Dir(sFile), sm.cfg.GetName()+"."+strconv.FormatInt(time.Now().Unix(), 10)+".json")
		if glog.V(5) {
			glog.Infof("loading %s table from URL source: urls=%v cache_file=%s fallback_file=%s", sm.cfg.GetName(), parsedURLs, newCacheFile, sFile)
		}
		candidateNeedsCleanup = true
		tableReader, indx, err = sm.loadTableFromURL(ctx, sm.cfg, newCacheFile)
		if err != nil {
			glog.Errorf("failed to load %s table from URL: %v", sm.cfg.Name, err)
			// URL source failed, attempt to load from file but marked as stale
			// Checking if the file exists and not older than ExpiredAfter duration
			tableReader, err = sm.loadTableFromFile(sFile)
			if err != nil {
				glog.Errorf("failed to load %s table from file %s: %v", sm.cfg.Name, sFile, err)
				if !sm.cfg.RequireInitial {
					return nil, SnapshotUnavailable, nil
				}
				return nil, SnapshotUnavailable, fmt.Errorf("failed to load %s table from file %s: %v", sm.cfg.GetName(), sFile, err)
			}
			oldSnapshot = true
			snapshotSrc = sFile
		} else {
			snapshotSrc = parsedURLs[indx].String()
		}
	}
	// Here need to call Build
	store, metadata, err := sm.builder.Decode(ctx, tableReader)
	if err != nil {
		if tableReader != nil {
			tableReader.Close()
		}
		if !sm.cfg.RequireInitial {
			return nil, SnapshotUnavailable, nil
		}
		return nil, SnapshotUnavailable, fmt.Errorf("failed to decode table: %v", err)
	}
	// Closing reader if it is not nil, to avoid resource leak
	if tableReader != nil {
		tableReader.Close()
	}
	if store == nil {
		if !sm.cfg.RequireInitial {
			return nil, SnapshotUnavailable, nil
		}
		return nil, SnapshotUnavailable, fmt.Errorf("table is nil")
	}

	if err := sm.builder.Check(ctx, store); err != nil {
		if !sm.cfg.RequireInitial {
			return nil, SnapshotUnavailable, nil
		}
		return nil, SnapshotUnavailable, fmt.Errorf("failed to check table: %v", err)
	}
	snap.Metadata = &metadata
	snapshotTime := tableGeneratedAt(&metadata)
	status = SnapshotFresh
	if oldSnapshot {
		fs, err := os.Stat(snapshotSrc)
		if err != nil {
			glog.Errorf("%s file %s access error: %v, cannot load stale snapshot", sm.cfg.GetName(), snapshotSrc, err)
			if !sm.cfg.RequireInitial {
				return nil, SnapshotUnavailable, nil
			}
			return nil, SnapshotUnavailable, fmt.Errorf("failed to load %s table from file %s: %v", sm.cfg.Name, snapshotSrc, err)
		}
		if glog.V(5) {
			glog.Infof("falling back to stale  file: file=%s mod_time=%s age=%s", snapshotSrc, fs.ModTime().UTC().Format(time.RFC3339), time.Since(fs.ModTime()))
		}
		snapshotTime = fs.ModTime()
		if generatedAt := tableGeneratedAt(&metadata); !generatedAt.IsZero() {
			snapshotTime = generatedAt
		}
	}
	freshnessTime := snapshotTime
	now := time.Now().UTC()
	if freshnessTime.IsZero() || freshnessTime.After(now) {
		freshnessTime = now
	}
	age := now.Sub(freshnessTime)
	if sm.cfg.AllowExpiredFileSnapshot && sm.cfg.SourceType == "file" {
		// If expired file snapshot is allowed, we override the age to a small value to prevent it from being considered expired immediately.
		age = 60 * time.Second
	}
	if age > sm.cfg.ExpireAfter {
		glog.Errorf("%s source %s generated at %s is older than ExpireAfter duration", sm.cfg.GetName(), snapshotSrc, snapshotTime.UTC().Format(time.RFC3339))
		if !sm.cfg.RequireInitial {
			return nil, SnapshotUnavailable, nil
		}
		return nil, SnapshotUnavailable, fmt.Errorf("failed to load %s snapshot from %s: expired", sm.cfg.GetName(), snapshotSrc)
	}
	if oldSnapshot || age > sm.cfg.StaleAfter {
		status = SnapshotStale
	}
	if sType == "url" {
		if sFile != "" && !oldSnapshot {
			// All check of the downloaded table is done, now we can rename the cache file to the final file name
			if glog.V(5) {
				glog.Infof("promoting downloaded cache_file=%s final_file=%s", newCacheFile, sFile)
			}
			tf, err := os.CreateTemp(filepath.Dir(sFile), sm.cfg.GetName()+".*.json")
			if err != nil {
				glog.Errorf("failed to create temp cache file: %v", err)
				if !sm.cfg.RequireInitial {
					return nil, SnapshotUnavailable, nil
				}
				return nil, SnapshotUnavailable, fmt.Errorf("failed to create temp cache file: %v", err)
			}
			renameSucceeded := false
			defer func() {
				if tf != nil {
					_ = tf.Close()
					if !renameSucceeded {
						_ = os.Remove(tf.Name())
					}
				}
			}()
			cf, err := os.Open(newCacheFile)
			if err != nil {
				glog.Errorf("failed to open cache file %s: %v", newCacheFile, err)
				if !sm.cfg.RequireInitial {
					return nil, SnapshotUnavailable, nil
				}
				return nil, SnapshotUnavailable, fmt.Errorf("failed to open cache file %s: %v", newCacheFile, err)
			}
			defer func() {
				if cf != nil {
					_ = cf.Close()
				}
			}()
			_, err = io.Copy(tf, cf)
			if err != nil {
				glog.Errorf("failed to copy cache file to temp cache file: %v", err)
				if !sm.cfg.RequireInitial {
					return nil, SnapshotUnavailable, nil
				}
				return nil, SnapshotUnavailable, fmt.Errorf("failed to copy cache file to temp cache file: %v", err)
			}
			if err := cf.Close(); err != nil {
				glog.Errorf("failed to close cache file %s: %v", newCacheFile, err)
				if !sm.cfg.RequireInitial {
					return nil, SnapshotUnavailable, nil
				}
				return nil, SnapshotUnavailable, fmt.Errorf("failed to close cache file %s: %v", newCacheFile, err)
			}
			if err := tf.Close(); err != nil {
				glog.Errorf("failed to close temp cache file %s: %v", tf.Name(), err)
				if !sm.cfg.RequireInitial {
					return nil, SnapshotUnavailable, nil
				}
				return nil, SnapshotUnavailable, fmt.Errorf("failed to close temp cache file %s: %v", tf.Name(), err)
			}

			if err := os.Rename(tf.Name(), sFile); err != nil {
				glog.Errorf("failed to rename temp cache file to final file: %v", err)
				if !sm.cfg.RequireInitial {
					return nil, SnapshotUnavailable, nil
				}
				return nil, SnapshotUnavailable, fmt.Errorf("failed to rename temp cache file to final file: %v", err)
			}
			renameSucceeded = true
			if glog.V(5) {
				glog.Infof("promoted downloaded cache: temp_file=%s final_file=%s", tf.Name(), sFile)
			}
			// Safe to revmove the cache file now
			if err := os.Remove(newCacheFile); err != nil {
				glog.Errorf("failed to remove cache file %s: %v", newCacheFile, err)
			} else {
				if glog.V(5) {
					glog.Infof("removed downloaded cache_file=%s", newCacheFile)
				}
				candidateNeedsCleanup = false
			}
		}
	}
	snap.Store = store
	snap.Source = snapshotSrc
	snap.LoadedAt = time.Now()
	snap.Metadata.GeneratedAt = snapshotTime
	snap.ID = fmt.Sprintf("%s-%d", sm.cfg.GetName(), snap.LoadedAt.UnixNano())
	snap.EntriesCount = metadata.EntriesCount

	return snap, status, nil
}

func tableGeneratedAt(meta *SnapshotMetadata) time.Time {
	if meta == nil {
		return time.Time{}
	}
	return meta.GeneratedAt
}

func (sm *SnapshotManager[T]) loadTableFromFile(fn string) (io.ReadCloser, error) {
	if fn == "" {
		return nil, fmt.Errorf("file is not specified")
	}

	f, err := os.Open(fn)
	if err != nil {
		return nil, fmt.Errorf("failed to open file %s: %v", fn, err)
	}
	if glog.V(5) {
		if fs, err := f.Stat(); err == nil {
			glog.Infof("loading file: file=%s size=%d format=%s", fn, fs.Size(), filepath.Ext(fn))
		} else {
			glog.Infof("loading file: file=%s format=%s stat_error=%v", fn, filepath.Ext(fn), err)
		}
		logTableMemory(sm.cfg.Name, "before_load_file")
	}
	switch filepath.Ext(fn) {
	case ".json":
		return f, nil
	default:
		if f != nil {
			_ = f.Close()
		}
		return nil, fmt.Errorf("%w: %s", SnapshotErrInvalidSourceFormat, filepath.Ext(fn))
	}
}

func (sm *SnapshotManager[T]) loadTableFromURL(ctx context.Context, cfg *SourceConfig, cacheFile string) (io.ReadCloser, int, error) {
	var err error
	if cfg == nil {
		return nil, 0, fmt.Errorf("validator config is nil")
	}
	parsedURLs, err := parseURLs(cfg.SourceURLs)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to parse table URLs: %v", err)
	}
	if len(parsedURLs) == 0 {
		return nil, 0, fmt.Errorf("no table URLs provided for source type \"url\"")
	}
	indx, err := downloadAndStoreFromURL(ctx, cfg, cacheFile)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to download table file from URL: %v", err)
	}
	switch strings.ToLower(cfg.SourceFormat) {
	case "json":
		if glog.V(5) {
			glog.Infof("parsing downloaded table cache: cache_file=%s", cacheFile)
			logTableMemory(sm.cfg.Name, "before_parse_downloaded_cache")
		}
		tbl, err := sm.loadTableFromFile(cacheFile)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to load table from file %s: %v", cacheFile, err)
		}
		if glog.V(5) {
			glog.Infof("parsed downloaded table cache_file=%s", cacheFile)
		}
		return tbl, indx, nil
	default:
		return nil, 0, fmt.Errorf("%w: %s", SnapshotErrInvalidSourceFormat, cfg.SourceFormat)
	}
}

func downloadAndStoreFromURL(ctx context.Context, cfg *SourceConfig, cacheFile string) (int, error) {
	if cfg == nil {
		return 0, fmt.Errorf("validator config is nil")
	}
	if len(cfg.SourceURLs) == 0 {
		return 0, fmt.Errorf("no table URLs provided for source type \"url\"")
	}
	if cfg.MaxResponseBytes <= 0 {
		return 0, fmt.Errorf("invalid max response bytes: %d", cfg.MaxResponseBytes)
	}
	parsedURLs, err := parseURLs(cfg.SourceURLs)
	if err != nil {
		return 0, fmt.Errorf("failed to parse table URLs: %v", err)
	}
	if len(parsedURLs) == 0 {
		return 0, fmt.Errorf("no valid table URLs provided for source type \"url\"")
	}
	for _, item := range parsedURLs {
		if item.Scheme != "https" {
			return 0, fmt.Errorf("%w: invalid table URL scheme %s, must be https", SnapshotErrInvalidSourceURL, item.Scheme)
		}
	}
	var indx int

	for indx = 0; indx < len(parsedURLs); indx++ {
		if glog.V(5) {
			glog.Infof("downloading file: url=%s cache_file=%s timeout=%s max_response_bytes=%d",
				parsedURLs[indx].String(), cacheFile, cfg.FetchTimeout, cfg.MaxResponseBytes)
		}
		err := downloadTableFile(ctx, parsedURLs[indx], cfg.FetchTimeout, cfg.MaxResponseBytes, cacheFile)
		if err != nil {
			glog.Errorf("failed to download table file from URL %s: %v", parsedURLs[indx].String(), err)
			continue
		}
		if glog.V(5) {
			glog.Infof("downloaded table file: url=%s cache_file=%s url_index=%d", parsedURLs[indx].String(), cacheFile, indx)
		}
		return indx, nil
	}

	return 0, fmt.Errorf("failed to download table file from all URLs")
}

func logTableMemory(name, stage string) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	glog.Infof("%s memory: stage=%s alloc_mib=%d total_alloc_mib=%d sys_mib=%d heap_alloc_mib=%d heap_sys_mib=%d heap_inuse_mib=%d num_gc=%d",
		name, stage, bytesToMiB(m.Alloc), bytesToMiB(m.TotalAlloc), bytesToMiB(m.Sys),
		bytesToMiB(m.HeapAlloc), bytesToMiB(m.HeapSys), bytesToMiB(m.HeapInuse), m.NumGC)
}

func bytesToMiB(n uint64) uint64 {
	return n / 1024 / 1024
}

func downloadTableFile(ctx context.Context, purl *url.URL, timeout time.Duration, maxBytes int64, fn string) error {
	client := newHTTPClient(timeout)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, purl.String(), nil)
	if err != nil {
		return fmt.Errorf("failed to create HTTP request for URL %s: %v", purl.String(), err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to download table file from URL %s: %v", purl.String(), err)
	}
	defer resp.Body.Close()
	if glog.V(5) {
		glog.Infof("HTTP response: url=%s status_code=%d content_length=%d", purl.String(), resp.StatusCode, resp.ContentLength)
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("failed to download table file from URL %s: status code %d", purl.String(), resp.StatusCode)
	}
	if resp.ContentLength > maxBytes {
		return fmt.Errorf("table file from URL %s is too large: %d bytes, max allowed is %d bytes", purl.String(), resp.ContentLength, maxBytes)
	}
	f, err := os.Create(fn)
	if err != nil {
		return fmt.Errorf("failed to create local table file %s: %v", fn, err)
	}
	defer f.Close()
	limited := io.LimitReader(resp.Body, maxBytes+1)

	n, err := io.Copy(f, limited)
	if err != nil {
		return fmt.Errorf("failed to write table file to local file %s: %v", fn, err)
	}

	if n > maxBytes {
		return fmt.Errorf("table response exceeded max size")
	}
	if glog.V(5) {
		glog.Infof("wrote response to file: url=%s file=%s bytes=%d", purl.String(), fn, n)
	}

	return nil
}

var newHTTPClient = func(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment,
		},
	}
}

func (sm *SnapshotManager[T]) snapshotFreshnessTime(snapshot *Snapshot[T]) (time.Time, error) {
	fs, err := os.Stat(sm.cfg.SourceFile)
	if err != nil {
		return time.Time{}, err
	}
	modime := fs.ModTime()
	if sm.cfg.AllowExpiredFileSnapshot && sm.cfg.SourceType == "file" {
		modime = time.Now().UTC()
	}
	return effectiveSnapshotFreshnessTime(snapshot, modime), nil
}

func effectiveSnapshotFreshnessTime[T any](snapshot *Snapshot[T], fallback time.Time) time.Time {
	if snapshot == nil {
		return fallback
	}
	if snapshot.Metadata == nil {
		if !snapshot.LoadedAt.IsZero() {
			return snapshot.LoadedAt
		}
		return fallback
	}
	if !snapshot.Metadata.GeneratedAt.IsZero() {
		now := time.Now().UTC()
		if !snapshot.Metadata.GeneratedAt.After(now) {
			return snapshot.Metadata.GeneratedAt
		}
		fallbackTime := fallback
		if !snapshot.LoadedAt.IsZero() {
			fallbackTime = snapshot.LoadedAt
		}
		if glog.V(5) {
			glog.Infof("snapshot generated time is in the future, using fallback freshness time: generated_at=%s fallback=%s skew=%s",
				snapshot.Metadata.GeneratedAt.UTC().Format(time.RFC3339), fallbackTime.UTC().Format(time.RFC3339), snapshot.Metadata.GeneratedAt.Sub(now))
		}
		return fallbackTime
	}
	if !snapshot.LoadedAt.IsZero() {
		return snapshot.LoadedAt
	}
	return fallback
}

const (
	makeBeforeExpireMaxLead = 3 * time.Minute
	makeBeforeExpireMinLead = 10 * time.Second
	makeBeforeExpireDivisor = 10
)

// makeBeforeExpireLead returns how long before the expiry deadline a candidate snapshot
// should be built: 10% of expireAfter, capped at 3 minutes. It returns 0 when the lead
// is shorter than 10 seconds, meaning the make-before-expire step should be disabled.
func makeBeforeExpireLead(expireAfter time.Duration) time.Duration {
	lead := expireAfter / makeBeforeExpireDivisor
	if lead > makeBeforeExpireMaxLead {
		lead = makeBeforeExpireMaxLead
	}
	if lead < makeBeforeExpireMinLead {
		return 0
	}
	return lead
}

// resetMakeBeforeExpireTimer arms the timer to fire makeBeforeExpireLead before the
// snapshot expires, or stops it when the make-before-expire step is disabled.
func resetMakeBeforeExpireTimer(timer *time.Timer, freshnessTime time.Time, expireAfter time.Duration) {
	lead := makeBeforeExpireLead(expireAfter)
	if lead == 0 {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		return
	}
	resetTimer(timer, snapshotTimerDuration(freshnessTime, expireAfter-lead))
}

func snapshotTimerDuration(snapshotTime time.Time, after time.Duration) time.Duration {
	d := time.Until(snapshotTime.Add(after))
	if d < 0 {
		return 0
	}
	return d
}

func resetTimer(timer *time.Timer, d time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(d)
}

func (sm *SnapshotManager[T]) markSnapshotUnavailable() {
	state := SnapshotUnavailable
	var s *Snapshot[T]
	s = nil
	sm.current.Store(s)
	sm.status.Store(&state)
}

func (sm *SnapshotManager[T]) recordSnapshotLoadSuccess(started time.Time) {
	if sm == nil {
		return
	}
	sm.snapshotRefreshSuccessTotal.Add(1)
	sm.snapshotRefreshDurationSeconds.Store(int64(time.Since(started).Seconds()))
	sm.snapshotRefreshLastSuccessTimestampSeconds.Store(time.Now().UTC().Unix())
	sm.snapshotSwapsTotal.Add(1)
}

func parseURLs(urls []string) ([]*url.URL, error) {
	parsedURLs := make([]*url.URL, 0, len(urls))
	for _, item := range urls {
		purl, err := url.Parse(item)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid table URL %s", SnapshotErrInvalidSourceURL, item)
		}
		if purl.Scheme != "https" || purl.Host == "" {
			return nil, fmt.Errorf("%w: invalid table URL %s, must be https with a valid host", SnapshotErrInvalidSourceURL, item)
		}
		parsedURLs = append(parsedURLs, purl)
	}
	return parsedURLs, nil
}
