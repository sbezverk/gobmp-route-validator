package rpki

import (
	"context"
	"os"
	"time"

	"github.com/golang/glog"
)

func (v *Validator) manager(ctx context.Context) {
	if v == nil || v.cfg == nil {
		glog.Errorf("validator or validator config is nil, cannot start manager")
		return
	}
	if glog.V(5) {
		glog.Infof("RPKI validator manager running: source_type=%s vrp_file=%s refresh_interval=%s load_retry_interval=%s stale_after=%s expire_after=%s",
			v.cfg.SourceType, v.cfg.VRPFile, v.cfg.RefreshInterval, v.cfg.LoadRetryInterval, v.cfg.StaleAfter, v.cfg.ExpireAfter)
	}
start:
	// Main life cycle loop of the validator manager. It is responsible for loading and refreshing the snapshot of the validator.
	for {
		// If the snapshot initially has not been loaded, we need to load it first
		if v.snapshot.Load() == nil || v.snapshot.Load().table == nil {
			if glog.V(5) {
				glog.Infof("RPKI snapshot unavailable, entering initial load loop")
			}
			// Snapshot load loop
			loadRetryTimer := time.NewTimer(1 * time.Millisecond)
			for {
				select {
				case <-loadRetryTimer.C:
					loadRetryTimer.Stop()
					// snapshot is not loaded, need to initiate the loading process
					if glog.V(5) {
						glog.Infof("RPKI manager attempting snapshot load")
					}
					loadStarted := time.Now()
					newValidator, err := NewValidator(v.cfg, nil)
					if err != nil {
						// log the error and retry after a delay
						glog.Errorf("failed to create new snapshot: %v\n", err)
						v.rpkiRefreshFailureTotal.Add(1)
						if glog.V(5) {
							glog.Infof("RPKI manager will retry snapshot load after %s", v.cfg.LoadRetryInterval)
						}
						loadRetryTimer = time.NewTimer(v.cfg.LoadRetryInterval)
					} else {
						if newValidator.snapshot.Load() != nil && newValidator.snapshot.Load().table != nil {
							state := newValidator.SnapshotStatus.Load()
							v.snapshot.Store(newValidator.snapshot.Load())
							v.SnapshotStatus.Store(state)
							v.recordSnapshotLoadSuccess(loadStarted)
							if glog.V(5) {
								snapshot := newValidator.snapshot.Load()
								glog.Infof("RPKI manager loaded snapshot: status=%s vrps=%d ipv4=%d ipv6=%d source=%s",
									v.getSnapshotStatus().String(), snapshot.VRPCount, snapshot.IPV4Count, snapshot.IPV6Count, newValidator.snapshotSrc)
							}
							continue start
						} else {
							// Table is nil, retry after a delay
							glog.Errorf("snapshot table is nil, retrying to load after %v\n", v.cfg.LoadRetryInterval)
							v.rpkiRefreshFailureTotal.Add(1)
							if glog.V(5) {
								glog.Infof("RPKI manager snapshot load produced no table, retry_after=%s", v.cfg.LoadRetryInterval)
							}
							loadRetryTimer = time.NewTimer(v.cfg.LoadRetryInterval)
						}
					}
				case <-ctx.Done():
					if glog.V(5) {
						glog.Infof("RPKI manager stopping during initial load loop: %v", ctx.Err())
					}
					return
				}
			}
		} else {
			// Snapshot refresh loop
			snapshotGenTime, err := v.snapshotFreshnessTime(v.snapshot.Load())
			if err != nil {
				glog.Errorf("failed to stat VRP file %s: %v\n", v.cfg.VRPFile, err)
				v.markSnapshotUnavailable()
				continue start
			}
			refreshTimer := time.NewTimer(v.cfg.RefreshInterval)
			staleTimer := time.NewTimer(snapshotTimerDuration(snapshotGenTime, v.cfg.StaleAfter))
			expireTimer := time.NewTimer(snapshotTimerDuration(snapshotGenTime, v.cfg.ExpireAfter))
			if glog.V(5) {
				glog.Infof("RPKI manager entering refresh loop: vrp_file=%s freshness_time=%s refresh_interval=%s stale_after=%s expire_after=%s",
					v.cfg.VRPFile, snapshotGenTime.UTC().Format(time.RFC3339), v.cfg.RefreshInterval, v.cfg.StaleAfter, v.cfg.ExpireAfter)
			}
			for {
				select {
				case <-expireTimer.C:
					// Snapshot has expired, we need to reload it
					expireTimer.Stop()
					refreshTimer.Stop()
					staleTimer.Stop()
					state := SnapshotExpired
					snapshot := &Snapshot{
						table: nil,
					}
					v.snapshot.Store(snapshot)
					v.SnapshotStatus.Store(&state)
					if glog.V(5) {
						glog.Infof("RPKI snapshot expired: vrp_file=%s expire_after=%s", v.cfg.VRPFile, v.cfg.ExpireAfter)
					}
					continue start
				case <-staleTimer.C:
					state := SnapshotStale
					v.SnapshotStatus.Store(&state)
					if glog.V(5) {
						glog.Infof("RPKI snapshot marked stale: stale_after=%s", v.cfg.StaleAfter)
					}
					resetTimer(staleTimer, v.cfg.StaleAfter)
				case <-refreshTimer.C:
					// Refresh the snapshot
					// If successful, reset the refresh timer; if failed, log the error and retry after a delay
					if glog.V(5) {
						glog.Infof("RPKI manager refreshing snapshot")
					}
					refreshStarted := time.Now()
					newValidator, err := NewValidator(v.cfg, nil)
					if err != nil {
						// log the error and retry after a delay
						glog.Errorf("failed to refresh snapshot: %v, using stale snapshot\n", err)
						v.rpkiRefreshFailureTotal.Add(1)
					} else {
						newSnapshot := newValidator.snapshot.Load()
						if newSnapshot != nil && newSnapshot.table != nil {
							snapshotGenTime, err = v.snapshotFreshnessTime(newSnapshot)
							if err != nil {
								glog.Errorf("failed to stat VRP file %s: %v\n", v.cfg.VRPFile, err)
								v.rpkiRefreshFailureTotal.Add(1)
								v.markSnapshotUnavailable()
								continue start
							}
							state := newValidator.SnapshotStatus.Load()
							v.snapshot.Store(newSnapshot)
							v.SnapshotStatus.Store(state)
							v.recordSnapshotLoadSuccess(refreshStarted)
							resetTimer(staleTimer, snapshotTimerDuration(snapshotGenTime, v.cfg.StaleAfter))
							resetTimer(expireTimer, snapshotTimerDuration(snapshotGenTime, v.cfg.ExpireAfter))
							if glog.V(5) {
								glog.Infof("RPKI manager refreshed snapshot: status=%s vrps=%d ipv4=%d ipv6=%d source=%s freshness_time=%s",
									v.getSnapshotStatus().String(), newSnapshot.VRPCount, newSnapshot.IPV4Count, newSnapshot.IPV6Count,
									newValidator.snapshotSrc, snapshotGenTime.UTC().Format(time.RFC3339))
							}
						} else {
							v.rpkiRefreshFailureTotal.Add(1)
						}
					}
					refreshTimer = time.NewTimer(v.cfg.RefreshInterval)
				case <-ctx.Done():
					if glog.V(5) {
						glog.Infof("RPKI manager stopping during refresh loop: %v", ctx.Err())
					}
					return
				}
			}
		}
	}
}

func (v *Validator) snapshotFreshnessTime(snapshot *Snapshot) (time.Time, error) {
	fs, err := os.Stat(v.cfg.VRPFile)
	if err != nil {
		return time.Time{}, err
	}
	return effectiveSnapshotFreshnessTime(snapshot, fs.ModTime()), nil
}

func effectiveSnapshotFreshnessTime(snapshot *Snapshot, fallback time.Time) time.Time {
	if snapshot == nil {
		return fallback
	}
	if !snapshot.GeneratedAt.IsZero() {
		now := time.Now().UTC()
		if !snapshot.GeneratedAt.After(now) {
			return snapshot.GeneratedAt
		}
		fallbackTime := fallback
		if !snapshot.LoadedAt.IsZero() {
			fallbackTime = snapshot.LoadedAt
		}
		if glog.V(5) {
			glog.Infof("RPKI snapshot generated time is in the future, using fallback freshness time: generated_at=%s fallback=%s skew=%s",
				snapshot.GeneratedAt.UTC().Format(time.RFC3339), fallbackTime.UTC().Format(time.RFC3339), snapshot.GeneratedAt.Sub(now))
		}
		return fallbackTime
	}
	if !snapshot.LoadedAt.IsZero() {
		return snapshot.LoadedAt
	}
	return fallback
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

func (v *Validator) markSnapshotUnavailable() {
	state := SnapshotUnavailable
	snapshot := &Snapshot{
		table: nil,
	}
	v.snapshot.Store(snapshot)
	v.SnapshotStatus.Store(&state)
}

func (v *Validator) recordSnapshotLoadSuccess(started time.Time) {
	if v == nil {
		return
	}
	v.rpkiRefreshSuccessTotal.Add(1)
	v.rpkiRefreshDurationSeconds.Store(int64(time.Since(started).Seconds()))
	v.rpkiRefreshLastSuccessTimestampSeconds.Store(time.Now().UTC().Unix())
	v.rpkiSnapshotSwapsTotal.Add(1)
}
