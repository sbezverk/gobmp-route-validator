package rpki

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/gaissmai/bart"
	statsserver "github.com/sbezverk/tools/stats_server"
)

type Route struct {
	Prefix    string
	PrefixLen int
	OriginAS  uint32
}

type VRP struct {
	Prefix      netip.Prefix
	MaxLen      int
	ASN         uint32
	TrustAnchor string
	Source      string
}

type ValidationState int

const (
	Valid ValidationState = iota + 1
	Invalid
	NotFound
	Unavailable
)

const (
	ValidationReasonMatchingROA             = "matching_roa"
	ValidationReasonOriginASMismatch        = "origin_as_mismatch"
	ValidationReasonPrefixLengthExceeded    = "prefix_length_exceeded"
	ValidationReasonNoCoveringROA           = "no_covering_roa"
	ValidationReasonInvalidRoute            = "invalid_route"
	ValidationReasonInvalidOriginAS         = "invalid_origin_as"
	ValidationReasonSnapshotUnavailable     = "snapshot_unavailable"
	ValidationReasonValidatorNotInitialized = "validator_not_initialized"
)

func (s ValidationState) String() string {
	switch s {
	case Valid:
		return "valid"
	case Invalid:
		return "invalid"
	case NotFound:
		return "not_found"
	case Unavailable:
		return "unavailable"
	default:
		return "unknown"
	}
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

type ValidationResult struct {
	State               ValidationState
	Reason              string
	RoutePrefix         netip.Prefix
	RouteOriginAS       uint32
	SnapshotID          string
	SnapshotGeneratedAt time.Time
	SnapshotLoadedAt    time.Time
	SnapshotStatus      SnapshotState
}

type Snapshot struct {
	ID            string
	table         *bart.Table[vrpBucket]
	GeneratedAt   time.Time
	LoadedAt      time.Time
	VRPCount      int
	IPV4Count     int
	IPV6Count     int
	Source        string
	BuildDuration time.Duration
	Warnings      []string
}

type Validator struct {
	snapshotSrc                            string
	snapshot                               atomic.Pointer[Snapshot]
	SnapshotStatus                         atomic.Pointer[SnapshotState]
	cfg                                    *ValidatorConfig
	statsSrv                               statsserver.StatsServer
	rpkiSnapshotVRPsTotal                  atomic.Int64
	rpkiSnapshotIPv4VRPsTotal              atomic.Int64
	rpkiSnapshotIPv6VRPsTotal              atomic.Int64
	rpkiSnapshotAgeSeconds                 atomic.Int64
	rpkiRefreshSuccessTotal                atomic.Int64
	rpkiRefreshFailureTotal                atomic.Int64
	rpkiRefreshDurationSeconds             atomic.Int64
	rpkiRefreshLastSuccessTimestampSeconds atomic.Int64
	rpkiValidateTotal                      atomic.Int64
	rpkiValidateInvalidTotal               atomic.Int64
	rpkiValidateDurationMaxMs              atomic.Int64
	rpkiValidateDurationMaxMicroseconds    atomic.Int64
	rpkiSnapshotSwapsTotal                 atomic.Int64
	rpkiSourceBytesTotal                   atomic.Int64
}

type RPKIStatsSnapshot struct {
	RPKISnapshotVRPsTotal                  int64 `json:"rpki_snapshot_vrps_total"`
	RPKISnapshotIPv4VRPsTotal              int64 `json:"rpki_snapshot_ipv4_vrps_total"`
	RPKISnapshotIPv6VRPsTotal              int64 `json:"rpki_snapshot_ipv6_vrps_total"`
	RPKISnapshotAgeSeconds                 int64 `json:"rpki_snapshot_age_seconds"`
	RPKIRefreshSuccessTotal                int64 `json:"rpki_refresh_success_total"`
	RPKIRefreshFailureTotal                int64 `json:"rpki_refresh_failure_total"`
	RPKIRefreshDurationSeconds             int64 `json:"rpki_refresh_duration_seconds"`
	RPKIRefreshLastSuccessTimestampSeconds int64 `json:"rpki_refresh_last_success_timestamp_seconds"`
	RPKIValidateTotal                      int64 `json:"rpki_validate_total"`
	RPKIValidateInvalidTotal               int64 `json:"rpki_validate_invalid_total"`
	RPKIValidateDurationMaxMs              int64 `json:"rpki_validate_duration_max_ms"`
	RPKIValidateDurationMaxMicroseconds    int64 `json:"rpki_validate_duration_max_microseconds"`
	RPKISnapshotSwapsTotal                 int64 `json:"rpki_snapshot_swaps_total"`
	RPKISourceBytesTotal                   int64 `json:"rpki_source_bytes_total"`
}

func (v *Validator) GetStatsSnapshot() RPKIStatsSnapshot {
	if v == nil {
		return RPKIStatsSnapshot{}
	}
	stats := RPKIStatsSnapshot{
		RPKISnapshotVRPsTotal:                  v.rpkiSnapshotVRPsTotal.Load(),
		RPKISnapshotIPv4VRPsTotal:              v.rpkiSnapshotIPv4VRPsTotal.Load(),
		RPKISnapshotIPv6VRPsTotal:              v.rpkiSnapshotIPv6VRPsTotal.Load(),
		RPKISnapshotAgeSeconds:                 v.rpkiSnapshotAgeSeconds.Load(),
		RPKIRefreshSuccessTotal:                v.rpkiRefreshSuccessTotal.Load(),
		RPKIRefreshFailureTotal:                v.rpkiRefreshFailureTotal.Load(),
		RPKIRefreshDurationSeconds:             v.rpkiRefreshDurationSeconds.Load(),
		RPKIRefreshLastSuccessTimestampSeconds: v.rpkiRefreshLastSuccessTimestampSeconds.Load(),
		RPKIValidateTotal:                      v.rpkiValidateTotal.Load(),
		RPKIValidateInvalidTotal:               v.rpkiValidateInvalidTotal.Load(),
		RPKIValidateDurationMaxMs:              v.rpkiValidateDurationMaxMs.Load(),
		RPKIValidateDurationMaxMicroseconds:    v.rpkiValidateDurationMaxMicroseconds.Load(),
		RPKISnapshotSwapsTotal:                 v.rpkiSnapshotSwapsTotal.Load(),
		RPKISourceBytesTotal:                   v.rpkiSourceBytesTotal.Load(),
	}
	if snapshot := v.snapshot.Load(); snapshot != nil {
		stats.RPKISnapshotVRPsTotal = int64(snapshot.VRPCount)
		stats.RPKISnapshotIPv4VRPsTotal = int64(snapshot.IPV4Count)
		stats.RPKISnapshotIPv6VRPsTotal = int64(snapshot.IPV6Count)
		freshnessTime := effectiveSnapshotFreshnessTime(snapshot, snapshot.LoadedAt)
		if !freshnessTime.IsZero() {
			age := int64(time.Since(freshnessTime).Seconds())
			if age < 0 {
				age = 0
			}
			stats.RPKISnapshotAgeSeconds = age
		}
	}
	return stats
}

func (v *Validator) GetStatsJson() ([]byte, error) {
	stats := v.GetStatsSnapshot()
	return json.Marshal(stats)
}

func (v *Validator) getSnapshotStatus() SnapshotState {
	if v == nil {
		return SnapshotUnavailable
	}
	if v.SnapshotStatus.Load() == nil {
		return SnapshotUnavailable
	}
	return *v.SnapshotStatus.Load()
}

func (v *Validator) Validate(route *Route) (result ValidationResult, err error) {
	if v == nil {
		return ValidationResult{
			State:          Unavailable,
			Reason:         ValidationReasonValidatorNotInitialized,
			SnapshotStatus: SnapshotUnavailable,
		}, RPKIErrValidatorNotInitialized
	}
	validateStarted := time.Now()
	defer func() {
		v.rpkiValidateTotal.Add(1)
		if result.State == Invalid {
			v.rpkiValidateInvalidTotal.Add(1)
		}
		validateDuration := time.Since(validateStarted)
		updateMaxInt64(&v.rpkiValidateDurationMaxMs, validateDuration.Milliseconds())
		updateMaxInt64(&v.rpkiValidateDurationMaxMicroseconds, validateDuration.Microseconds())
	}()
	if route == nil {
		return ValidationResult{
			State:          Invalid,
			Reason:         ValidationReasonInvalidRoute,
			SnapshotStatus: v.getSnapshotStatus(),
		}, fmt.Errorf("%w: route object is nil", RPKIErrInvalidRouteObject)
	}
	if route.OriginAS == 0 {
		return ValidationResult{
			State:          Invalid,
			Reason:         ValidationReasonInvalidOriginAS,
			SnapshotStatus: v.getSnapshotStatus(),
		}, fmt.Errorf("%w: route object has invalid ASN %d", RPKIErrInvalidRouteObject, route.OriginAS)
	}
	snapshot := v.snapshot.Load()
	if snapshot == nil || snapshot.table == nil {
		return ValidationResult{
			State:          Unavailable,
			Reason:         ValidationReasonSnapshotUnavailable,
			SnapshotStatus: v.getSnapshotStatus(),
		}, RPKIErrValidatorNotInitialized
	}
	snapShotstate := v.getSnapshotStatus()
	prefix, err := netip.ParsePrefix(fmt.Sprintf("%s/%d", route.Prefix, route.PrefixLen))
	if err != nil {
		return ValidationResult{
			State:          Invalid,
			Reason:         ValidationReasonInvalidRoute,
			SnapshotStatus: snapShotstate,
		}, fmt.Errorf("%w: failed to parse prefix %s/%d: %v", RPKIErrInvalidRouteObject, route.Prefix, route.PrefixLen, err)
	}
	prefix = prefix.Masked()
	found := false
	originMatched := false
	for _, supernet := range snapshot.table.Supernets(prefix) {
		found = true
		if maxLength, ok := supernet.byASN[route.OriginAS]; ok {
			originMatched = true
			if maxLength >= route.PrefixLen {
				return ValidationResult{
					State:          Valid,
					Reason:         ValidationReasonMatchingROA,
					RoutePrefix:    prefix,
					RouteOriginAS:  route.OriginAS,
					SnapshotStatus: snapShotstate,
				}, nil
			}
		}
	}
	if found {
		reason := ValidationReasonOriginASMismatch
		if originMatched {
			reason = ValidationReasonPrefixLengthExceeded
		}
		return ValidationResult{
			State:          Invalid,
			Reason:         reason,
			RoutePrefix:    prefix,
			RouteOriginAS:  route.OriginAS,
			SnapshotStatus: snapShotstate,
		}, nil
	}
	return ValidationResult{
		State:          NotFound,
		Reason:         ValidationReasonNoCoveringROA,
		RoutePrefix:    prefix,
		RouteOriginAS:  route.OriginAS,
		SnapshotStatus: snapShotstate,
	}, nil
}

func updateMaxInt64(value *atomic.Int64, candidate int64) {
	if value == nil {
		return
	}
	for {
		current := value.Load()
		if candidate <= current {
			return
		}
		if value.CompareAndSwap(current, candidate) {
			return
		}
	}
}

func (v *Validator) Start(ctx context.Context) error {
	if v == nil {
		return fmt.Errorf("validator is nil, cannot start manager")
	}
	go v.manager(ctx)

	return nil
}

type ROA struct {
	ASN       string `json:"asn"`
	Prefix    string `json:"prefix"`
	MaxLength int    `json:"maxLength"`
	TA        string `json:"ta"`
}

type Metadata struct {
	Generated     int64  `json:"generated"`
	GeneratedTime string `json:"generatedTime"`
}

type VRPTable struct {
	Metadata Metadata `json:"metadata"`
	ROAs     []ROA    `json:"roas"`
	FileSize int64    `json:"fileSize,omitempty"`
}

type ValidatorConfig struct {
	SourceType        string
	SourceFormat      string
	VRPFile           string
	VRPURL            []string
	parsedURLs        []*url.URL
	cacheFile         string
	LoadRetryInterval time.Duration
	RefreshInterval   time.Duration
	RefreshJitter     time.Duration
	FetchTimeout      time.Duration
	MaxResponseBytes  int64
	StaleAfter        time.Duration
	ExpireAfter       time.Duration
	RequireInitial    bool
	LogInvalid        bool
	LogValid          bool
}
