package rpki

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/netip"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gaissmai/bart"
	"github.com/golang/glog"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp-route-validator/pkg/snapshot"
	statsserver "github.com/sbezverk/tools/stats_server"
)

type ValidationState uint8

func (s ValidationState) String() string {
	switch s {
	case ValidState:
		return "valid"
	case InvalidState:
		return "invalid"
	case NotFoundState:
		return "not_found"
	case UnavailableState:
		return "unavailable"
	default:
		return "unknown"
	}
}

type OriginASState uint8

const (
	OriginASValid OriginASState = iota
	OriginASNone
	OriginASInvalid
	OriginASUnknown
)

type Route struct {
	Prefix        string
	PrefixLen     int
	OriginAS      uint32
	OriginASState OriginASState
}

type VRP struct {
	Prefix      netip.Prefix
	MaxLen      int
	ASN         uint32
	TrustAnchor string
	Source      string
}

const (
	UnknownState ValidationState = iota
	ValidState
	InvalidState
	NotFoundState
	UnavailableState
)

const (
	ValidationReasonMatchingROA             commontypes.ValidationReason = "matching_roa"
	ValidationReasonOriginASMismatch        commontypes.ValidationReason = "origin_as_mismatch"
	ValidationReasonPrefixLengthExceeded    commontypes.ValidationReason = "prefix_length_exceeded"
	ValidationReasonNoCoveringROA           commontypes.ValidationReason = "no_covering_roa"
	ValidationReasonInvalidRoute            commontypes.ValidationReason = "invalid_route"
	ValidationReasonInvalidOriginAS         commontypes.ValidationReason = "invalid_origin_as"
	ValidationReasonOriginASUnknown         commontypes.ValidationReason = "origin_as_unknown"
	ValidationReasonOriginASNone            commontypes.ValidationReason = "origin_as_none"
	ValidationReasonSnapshotUnavailable     commontypes.ValidationReason = "snapshot_unavailable"
	ValidationReasonSnapshotExpired         commontypes.ValidationReason = "snapshot_expired"
	ValidationReasonValidatorNotInitialized commontypes.ValidationReason = "validator_not_initialized"
)

type ValidationResult struct {
	State         ValidationState
	Reason        commontypes.ValidationReason
	RoutePrefix   netip.Prefix
	RouteOriginAS uint32
	SnapshotState snapshot.SnapshotState
}

type vrpBucket struct {
	byASN map[uint32]int // origin ASN -> maxLength
}

type Store struct {
	bartTable    *bart.Table[vrpBucket]
	VRPCount     int64
	IPv4VRPCount int64
	IPv6VRPCount int64
}

var _ snapshot.SnapshotBuilder[Store] = &Validator{}
var _ statsserver.StatsProvider = &Validator{}

type Validator struct {
	snapshotMgr                         *snapshot.SnapshotManager[Store]
	cfg                                 *ValidatorConfig
	statsSrv                            statsserver.StatsServer
	rpkiValidateTotal                   atomic.Int64
	rpkiValidateInvalidTotal            atomic.Int64
	rpkiValidateDurationMaxMicroseconds atomic.Int64
}

func (v *Validator) Check(ctx context.Context, store *Store) error {
	if store == nil {
		return fmt.Errorf("rpki store is nil")
	}
	if store.bartTable == nil {
		return fmt.Errorf("rpki store has no BART table")
	}

	return nil
}

func (v *Validator) Decode(ctx context.Context, reader io.Reader) (*Store, snapshot.SnapshotMetadata, error) {
	var tbl VRPTable
	if glog.V(5) {
		glog.Info("decoding VRP table")
	}
	decoder := json.NewDecoder(reader)
	if err := decoder.Decode(&tbl); err != nil {
		return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("failed to unmarshal VRP table from json: %v", err)
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("failed to unmarshal VRP table from json: unexpected trailing json")
		}
		return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("failed to unmarshal VRP table from json: %v", err)
	}
	if tbl.Metadata.Generated == 0 {
		return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("vrp table metadata is missing generated timestamp")
	}
	if tbl.Metadata.GeneratedTime == "" {
		return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("vrp table metadata is missing generated time")
	}
	generatedAt := time.Unix(tbl.Metadata.Generated, 0)
	if tbl.Metadata.GeneratedTime != "" {
		if t, err := time.Parse(time.RFC3339, tbl.Metadata.GeneratedTime); err == nil {
			generatedAt = t
		} else {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("failed to parse generated time from VRP table metadata: %v", err)
		}
	}
	if glog.V(5) {
		glog.Infof("decoded VRP table: records=%d generated_time=%s", len(tbl.ROAs), generatedAt.UTC().Format(time.RFC3339))
	}

	if len(tbl.ROAs) == 0 {
		return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("vrp table has no ROAs")
	}
	var bartTable bart.Table[vrpBucket]
	store := Store{
		bartTable: &bartTable,
	}
	for _, roa := range tbl.ROAs {
		if roa.ASN == "" {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("roa is missing ASN")
		}
		if !strings.HasPrefix(roa.ASN, "AS") {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("roa ASN is not in the correct format: %s", roa.ASN)
		}
		asnStr := strings.TrimPrefix(roa.ASN, "AS")
		_, err := strconv.ParseUint(asnStr, 10, 32)
		if err != nil {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("roa ASN is not a valid number: %s", roa.ASN)
		}
		prefix, err := netip.ParsePrefix(roa.Prefix)
		if err != nil {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("failed to parse prefix %s: %v", roa.Prefix, err)
		}
		prefix = prefix.Masked()
		if prefix.Addr().Is4() {
			store.IPv4VRPCount++
			store.VRPCount++
		} else {
			store.IPv6VRPCount++
			store.VRPCount++
		}
		asn, err := strconv.ParseUint(asnStr, 10, 32)
		if err != nil {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("failed to parse ASN %s: %v", roa.ASN, err)
		}
		route, err := netip.ParsePrefix(roa.Prefix)
		if err != nil {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("roa prefix is not valid: %v", err)
		}
		if !route.IsValid() {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("roa prefix is not valid: %s", route)
		}
		if roa.MaxLength <= 0 {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("roa is missing max length")
		}
		if route.Addr().Is4() && roa.MaxLength > 32 {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("roa max length is invalid for IPv4 prefix: %d", roa.MaxLength)
		}
		if route.Addr().Is6() && roa.MaxLength > 128 {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("roa max length is invalid for IPv6 prefix: %d", roa.MaxLength)
		}
		if roa.MaxLength < route.Bits() {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("roa max length is less than the prefix length: %d", roa.MaxLength)
		}
		if roa.TA == "" {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("roa is missing trust anchor")
		}
		bucket, ok := bartTable.Get(prefix)
		if !ok {
			bucket = vrpBucket{
				byASN: make(map[uint32]int),
			}
		}
		if maxLength, ok := bucket.byASN[uint32(asn)]; !ok || roa.MaxLength > maxLength {
			bucket.byASN[uint32(asn)] = roa.MaxLength
		}
		bartTable.Insert(prefix, bucket)

	}

	return &store, snapshot.SnapshotMetadata{
		GeneratedAt:  generatedAt,
		EntriesCount: len(tbl.ROAs),
	}, nil
}

type RPKIStatsSnapshot struct {
	RPKISnapshotVRPsTotal     int64 `json:"rpki_snapshot_vrps_total"`
	RPKISnapshotIPv4VRPsTotal int64 `json:"rpki_snapshot_ipv4_vrps_total"`
	RPKISnapshotIPv6VRPsTotal int64 `json:"rpki_snapshot_ipv6_vrps_total"`

	RPKIValidateTotal                   int64 `json:"rpki_validate_total"`
	RPKIValidateInvalidTotal            int64 `json:"rpki_validate_invalid_total"`
	RPKIValidateDurationMaxMicroseconds int64 `json:"rpki_validate_duration_max_microseconds"`

	SnapshotStats snapshot.SnapshotStats `json:"snapshot_stats"`
}

func (v *Validator) GetStatsSnapshot() RPKIStatsSnapshot {
	if v == nil || v.snapshotMgr == nil {
		return RPKIStatsSnapshot{}
	}
	stats := RPKIStatsSnapshot{
		RPKIValidateTotal:                   v.rpkiValidateTotal.Load(),
		RPKIValidateInvalidTotal:            v.rpkiValidateInvalidTotal.Load(),
		RPKIValidateDurationMaxMicroseconds: v.rpkiValidateDurationMaxMicroseconds.Load(),
	}

	stats.SnapshotStats = v.snapshotMgr.GetStatsSnapshot()

	currentSnapshot, state := v.snapshotMgr.Current()
	if state == snapshot.SnapshotFresh || state == snapshot.SnapshotStale {
		if currentSnapshot != nil && currentSnapshot.Store != nil {
			stats.RPKISnapshotVRPsTotal = currentSnapshot.Store.VRPCount
			stats.RPKISnapshotIPv4VRPsTotal = currentSnapshot.Store.IPv4VRPCount
			stats.RPKISnapshotIPv6VRPsTotal = currentSnapshot.Store.IPv6VRPCount
		}
	}

	return stats
}

func (v *Validator) GetStatsJson() ([]byte, error) {
	stats := v.GetStatsSnapshot()
	return json.Marshal(stats)
}

func (v *Validator) Validate(route *Route) (result ValidationResult, err error) {
	if v == nil || v.snapshotMgr == nil || v.cfg == nil {
		return ValidationResult{
			State:         UnavailableState,
			Reason:        ValidationReasonValidatorNotInitialized,
			SnapshotState: snapshot.SnapshotUnavailable,
		}, RPKIErrValidatorNotInitialized
	}
	validateStarted := time.Now()
	defer func() {
		v.rpkiValidateTotal.Add(1)
		if result.State == InvalidState {
			v.rpkiValidateInvalidTotal.Add(1)
		}
		validateDuration := time.Since(validateStarted)
		updateMaxInt64(&v.rpkiValidateDurationMaxMicroseconds, validateDuration.Microseconds())
	}()
	snap, state := v.snapshotMgr.Current()
	switch state {
	case snapshot.SnapshotExpired:
		return ValidationResult{
			State:         UnknownState,
			SnapshotState: state,
			Reason:        ValidationReasonSnapshotExpired,
		}, nil
	case snapshot.SnapshotUnavailable:
		return ValidationResult{
			State:         UnknownState,
			SnapshotState: state,
			Reason:        ValidationReasonSnapshotUnavailable,
		}, nil
	}
	if snap == nil || snap.Store == nil {
		return ValidationResult{
			State:         UnknownState,
			SnapshotState: state,
			Reason:        ValidationReasonSnapshotUnavailable,
		}, RPKIErrSnapshotUnavailable
	}
	if route == nil {
		return ValidationResult{
			State:         InvalidState,
			Reason:        ValidationReasonInvalidRoute,
			SnapshotState: state,
		}, fmt.Errorf("%w: route object is nil", RPKIErrInvalidRouteObject)
	}
	if route.OriginASState == OriginASUnknown {
		return ValidationResult{
			State:         UnknownState,
			Reason:        ValidationReasonOriginASUnknown,
			SnapshotState: state,
		}, nil
	}
	if route.OriginASState == OriginASValid && route.OriginAS == 0 {
		return ValidationResult{
			State:         InvalidState,
			Reason:        ValidationReasonInvalidOriginAS,
			SnapshotState: state,
		}, fmt.Errorf("%w: route object has invalid ASN %d", RPKIErrInvalidRouteObject, route.OriginAS)
	}
	prefix, err := netip.ParsePrefix(fmt.Sprintf("%s/%d", route.Prefix, route.PrefixLen))
	if err != nil {
		return ValidationResult{
			State:         InvalidState,
			Reason:        ValidationReasonInvalidRoute,
			SnapshotState: state,
		}, fmt.Errorf("%w: failed to parse prefix %s/%d: %v", RPKIErrInvalidRouteObject, route.Prefix, route.PrefixLen, err)
	}
	prefix = prefix.Masked()
	found := false
	originMatched := false
	for _, supernet := range snap.Store.bartTable.Supernets(prefix) {
		found = true
		if route.OriginASState == OriginASValid {
			if maxLength, ok := supernet.byASN[route.OriginAS]; ok {
				originMatched = true
				if maxLength >= route.PrefixLen {
					return ValidationResult{
						State:         ValidState,
						Reason:        ValidationReasonMatchingROA,
						RoutePrefix:   prefix,
						RouteOriginAS: route.OriginAS,
						SnapshotState: state,
					}, nil
				}
			}
		}
	}
	if found && route.OriginASState == OriginASNone {
		return ValidationResult{
			State:         InvalidState,
			Reason:        ValidationReasonOriginASNone,
			RoutePrefix:   prefix,
			RouteOriginAS: route.OriginAS,
			SnapshotState: state,
		}, nil
	}
	if found {
		reason := ValidationReasonOriginASMismatch
		if originMatched {
			reason = ValidationReasonPrefixLengthExceeded
		}
		return ValidationResult{
			State:         InvalidState,
			Reason:        reason,
			RoutePrefix:   prefix,
			RouteOriginAS: route.OriginAS,
			SnapshotState: state,
		}, nil
	}
	return ValidationResult{
		State:         NotFoundState,
		Reason:        ValidationReasonNoCoveringROA,
		RoutePrefix:   prefix,
		RouteOriginAS: route.OriginAS,
		SnapshotState: state,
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
	SnapshotConfig snapshot.SourceConfig
	LogInvalid     bool
	LogValid       bool
}

func NewValidator(ctx context.Context, cfg *ValidatorConfig, statsSrv statsserver.StatsServer) (*Validator, error) {
	if cfg == nil {
		return nil, fmt.Errorf("validator config is nil")
	}
	localCfg := *cfg
	v := &Validator{
		cfg:      &localCfg,
		statsSrv: statsSrv,
	}
	if strings.TrimSpace(localCfg.SnapshotConfig.Name) == "" {
		localCfg.SnapshotConfig.Name = v.Name()
	}

	sm, err := snapshot.NewSnapshotManager(&localCfg.SnapshotConfig, v)
	if err != nil {
		return nil, fmt.Errorf("failed to create snapshot manager: %w", err)
	}
	v.snapshotMgr = sm
	if err := v.snapshotMgr.Start(ctx); err != nil {
		return nil, fmt.Errorf("failed to start snapshot manager: %w", err)
	}
	if statsSrv != nil {
		if err := statsSrv.RegisterStatsProvider(v.Name(), v); err != nil {
			glog.Errorf("failed to register RPKI stats provider: %v", err)
		}
	}

	return v, nil
}

func (v *Validator) Name() string {
	return "rpki-validator"
}
