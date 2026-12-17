package aspa

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/golang/glog"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp-route-validator/pkg/snapshot"
	"github.com/sbezverk/gobmp/pkg/bgp"
	statsserver "github.com/sbezverk/tools/stats_server"
)

type ASPA struct {
	Customer  string   `json:"customer"`
	Providers []string `json:"providers"`
	TA        string   `json:"ta"`
}

type Metadata struct {
	Generated     int64  `json:"generated"`
	GeneratedTime string `json:"generatedTime"`
}

type ASPATable struct {
	Metadata Metadata `json:"metadata"`
	ASPAs    []ASPA   `json:"aspas"`
	FileSize int64    `json:"fileSize,omitempty"`
}

type RouteSource uint8

const (
	RouteSourceBMP RouteSource = iota
	RouteSourceRISLiveViaBGPInjector
	RouteSourceCustomReplay
)

type providerSet map[uint32]struct{}

type ValidationState uint8

const (
	UnknownState ValidationState = iota
	ValidState
	InvalidState
)

func (s ValidationState) String() string {
	switch s {
	case ValidState:
		return "valid"
	case InvalidState:
		return "invalid"
	default:
		return "unknown"
	}
}

const (
	ValidationReasonUnknown                  commontypes.ValidationReason = "unknown"
	ValidationReasonValid                    commontypes.ValidationReason = "valid"
	ValidationReasonSnapshotUnavailable      commontypes.ValidationReason = "snapshot_unavailable"
	ValidationReasonSnapshotExpired          commontypes.ValidationReason = "snapshot_expired"
	ValidationReasonValidatorNotInitialized  commontypes.ValidationReason = "validator_not_initialized"
	ValidationReasonInvalidASPath            commontypes.ValidationReason = "invalid_as_path"
	ValidationReasonUnsupportedASPathSegment commontypes.ValidationReason = "unsupported_as_path_segment"
	ValidationReasonUnresolvedASTrans        commontypes.ValidationReason = "unresolved_as_trans"
	ValidationReasonPeerASNMismatch          commontypes.ValidationReason = "peer_asn_mismatch"
	ValidationReasonSyntheticASMissing       commontypes.ValidationReason = "synthetic_as_missing"
	ValidationReasonSyntheticASOnlyPath      commontypes.ValidationReason = "synthetic_as_only_path"
	ValidationReasonRoleNotSupported         commontypes.ValidationReason = "role_not_supported"
	ValidationReasonRoleRequired             commontypes.ValidationReason = "role_required"
	ValidationReasonNotProviderPlus          commontypes.ValidationReason = "not_provider_plus"
	ValidationReasonNoAttestation            commontypes.ValidationReason = "no_attestation"
)

type AuthorizationState uint8

const (
	UnknownAuthorization AuthorizationState = iota
	Authorized
	NoAttestation
	NotProviderPlus
)

type ASPair struct {
	CustomerAS uint32
	ProviderAS uint32
}

type ValidationResult struct {
	State           ValidationState
	InvalidPairs    []ASPair // pairs with NotProviderPlus
	UnknownPairs    []ASPair // pairs with NoAttestation
	UpstreamState   ValidationState
	DownstreamState ValidationState
	SnapshotState   snapshot.SnapshotState
	Reason          commontypes.ValidationReason
}

type Route struct {
	Prefix         string
	PrefixLen      int
	IsIPv4         bool
	ASPath         commontypes.ASPath
	PathFlags      commontypes.PathFlags
	PathError      error // set by the caller when the effective AS path could not be built
	PeerASN        uint32
	RouterIP       netip.Addr
	PeerIP         netip.Addr
	BMPSourceIP    netip.Addr
	LocalRouteRole *bgp.BGPRole
	PeerRouteRole  *bgp.BGPRole
	RouteSource    RouteSource
	Timestamp      time.Time
}

type Store struct {
	ProvidersByCustomer         map[uint32]providerSet
	EntriesCount                int64
	RecordsCount                int64
	CustomersCount              int64
	ProviderAuthorizationsCount int64
	AS0RecordsCount             int64
}

var _ snapshot.SnapshotBuilder[Store] = &Validator{}
var _ statsserver.StatsProvider = &Validator{}

type Validator struct {
	snapshotMgr *snapshot.SnapshotManager[Store]
	cfg         *ValidatorConfig
	statsSrv    statsserver.StatsServer

	aspaValidateTotal                   atomic.Int64
	aspaValidateValidTotal              atomic.Int64
	aspaValidateInvalidTotal            atomic.Int64
	aspaValidateUnknownTotal            atomic.Int64
	aspaValidateErrorTotal              atomic.Int64
	aspaValidateDurationMaxMicroseconds atomic.Int64

	aspaValidateReasonNotProviderPlusTotal     atomic.Int64
	aspaValidateReasonNoAttestationTotal       atomic.Int64
	aspaValidateReasonRoleRequiredTotal        atomic.Int64
	aspaValidateReasonSnapshotUnavailableTotal atomic.Int64

	aspaSnapshotRecordsTotal                atomic.Int64
	aspaSnapshotCustomersTotal              atomic.Int64
	aspaSnapshotProviderAuthorizationsTotal atomic.Int64
	aspaSnapshotAS0RecordsTotal             atomic.Int64
}

func (v *Validator) Decode(ctx context.Context, reader io.Reader) (*Store, snapshot.SnapshotMetadata, error) {
	var tbl ASPATable
	if glog.V(5) {
		glog.Info("decoding ASPA table")
	}
	decoder := json.NewDecoder(reader)
	if err := decoder.Decode(&tbl); err != nil {
		return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("failed to unmarshal aspa table from json: %v", err)
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("failed to unmarshal aspa table from json: unexpected trailing json")
		}
		return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("failed to unmarshal aspa table from json: %v", err)
	}
	generatedAt := time.Unix(tbl.Metadata.Generated, 0)
	if tbl.Metadata.GeneratedTime != "" {
		if t, err := time.Parse(time.RFC3339, tbl.Metadata.GeneratedTime); err == nil {
			generatedAt = t
		} else {
			return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("failed to parse generated time from aspa table metadata: %v", err)
		}
	}
	if glog.V(5) {
		glog.Infof("decoded ASPA table: records=%d generated_time=%s", len(tbl.ASPAs), generatedAt.UTC().Format(time.RFC3339))
	}
	if err := v.checkASPATable(ctx, &tbl); err != nil {
		return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("aspa table validation failed: %v", err)
	}
	store := &Store{
		ProvidersByCustomer: make(map[uint32]providerSet),
	}
	for _, aspa := range tbl.ASPAs {
		casn, _ := parseASN(aspa.Customer)
		pset, exists := store.ProvidersByCustomer[casn]
		if !exists {
			pset = make(providerSet)
		}
		pASNs := make(map[uint32]bool)
		for _, provider := range aspa.Providers {
			pasn, err := parseASN(provider)
			if err != nil {
				return nil, snapshot.SnapshotMetadata{}, fmt.Errorf("failed to parse provider ASN %s: %v", provider, err)
			}
			if exists := pASNs[pasn]; !exists {
				pASNs[pasn] = true
				pset[pasn] = struct{}{}
			}
		}
		store.ProvidersByCustomer[casn] = pset
	}
	for _, providers := range store.ProvidersByCustomer {
		if len(providers) > 1 {
			delete(providers, 0)
		}
	}
	// Store's EntriesCount is a number of unique customer ASNs in the ProvidersByCustomer map
	store.EntriesCount = int64(len(store.ProvidersByCustomer))
	store.RecordsCount = int64(len(tbl.ASPAs))
	store.CustomersCount = store.EntriesCount
	store.ProviderAuthorizationsCount = int64(countProviderAuthorizations(store))
	store.AS0RecordsCount = int64(countAS0Records(store))
	if glog.V(5) {
		glog.Infof("built ASPA store: records=%d customers=%d provider_authorizations=%d as0_records=%d",
			len(tbl.ASPAs), store.EntriesCount, store.ProviderAuthorizationsCount, store.AS0RecordsCount)
	}
	return store, snapshot.SnapshotMetadata{
		GeneratedAt: generatedAt,
		// Snapshot Metadata carries a total number of ASPA records
		EntriesCount: len(tbl.ASPAs),
	}, nil

}

func (v *Validator) Check(ctx context.Context, store *Store) error {
	// ProvidersByCustomer specific checks here
	if store == nil {
		return fmt.Errorf("aspa store is nil")
	}
	if len(store.ProvidersByCustomer) == 0 {
		return fmt.Errorf("aspa store has no providers by customer entries")
	}
	if int64(len(store.ProvidersByCustomer)) != store.EntriesCount {
		return fmt.Errorf("aspa store has %d providers by customer entries, but metadata says %d", int64(len(store.ProvidersByCustomer)), store.EntriesCount)
	}
	for customer, providers := range store.ProvidersByCustomer {
		if customer == 0 {
			return fmt.Errorf("aspa store has customer ASN 0")
		}
		if len(providers) == 0 {
			return fmt.Errorf("aspa store has customer ASN %d with no providers", customer)
		}
		for provider := range providers {
			if provider == 0 && len(providers) > 1 {
				return fmt.Errorf("aspa store has provider ASN 0 with multiple providers")
			}
			if provider == customer {
				return fmt.Errorf("aspa store has customer ASN %d equal to provider ASN %d", customer, provider)
			}
		}
	}

	return nil
}

func (v *Validator) checkASPATable(ctx context.Context, store *ASPATable) error {
	if store == nil {
		return fmt.Errorf("aspa table is nil")
	}
	if store.Metadata.Generated == 0 {
		return fmt.Errorf("aspa table metadata is missing generated timestamp")
	}
	if store.Metadata.GeneratedTime == "" {
		return fmt.Errorf("aspa table metadata is missing generated time")
	}
	if len(store.ASPAs) == 0 {
		return fmt.Errorf("aspa table has no ASPAs")
	}
	for _, aspa := range store.ASPAs {
		if aspa.Customer == "" {
			return fmt.Errorf("aspa is missing customer ASN")
		}
		casn, err := parseASN(aspa.Customer)
		if err != nil {
			return fmt.Errorf("aspa has invalid customer ASN %s: %v", aspa.Customer, err)
		}
		if casn == 0 {
			return fmt.Errorf("aspa has customer ASN 0")
		}
		if len(aspa.Providers) == 0 {
			return fmt.Errorf("aspa has no providers")
		}
		for _, provider := range aspa.Providers {
			if provider == "" {
				return fmt.Errorf("aspa has empty provider ASN")
			}
			pasn, err := parseASN(provider)
			if err != nil {
				return fmt.Errorf("aspa has invalid provider ASN %s: %v", provider, err)
			}
			if pasn == casn {
				return fmt.Errorf("aspa has customer ASN %d equal to provider ASN %d", casn, pasn)
			}
		}
		if aspa.TA == "" {
			return fmt.Errorf("aspa is missing trust anchor")
		}
	}

	return nil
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
	if localCfg.IsSyntheticSrc && localCfg.SyntheticAS == 0 {
		return nil, fmt.Errorf("synthetic source is enabled but synthetic AS number is not provided")
	}
	if strings.TrimSpace(localCfg.SnapshotConfig.Name) == "" {
		localCfg.SnapshotConfig.Name = v.Name()
	}
	if glog.V(5) {
		glog.Infof("creating ASPA validator: source_type=%s source_format=%s source_file=%s source_urls=%v require_initial=%t load_retry_interval=%s refresh_interval=%s fetch_timeout=%s max_response_bytes=%d stale_after=%s expire_after=%s synthetic_src=%t synthetic_as=%d",
			localCfg.SnapshotConfig.SourceType, localCfg.SnapshotConfig.SourceFormat, localCfg.SnapshotConfig.SourceFile, localCfg.SnapshotConfig.SourceURLs,
			localCfg.SnapshotConfig.RequireInitial, localCfg.SnapshotConfig.LoadRetryInterval, localCfg.SnapshotConfig.RefreshInterval, localCfg.SnapshotConfig.FetchTimeout,
			localCfg.SnapshotConfig.MaxResponseBytes, localCfg.SnapshotConfig.StaleAfter, localCfg.SnapshotConfig.ExpireAfter, localCfg.IsSyntheticSrc, localCfg.SyntheticAS)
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
			glog.Errorf("failed to register ASPA stats provider: %v", err)
		}
	}

	return v, nil
}

func (v *Validator) Name() string {
	return "aspa-validator"
}

func (v *Validator) prepareASPath(asPath []uint32) []uint32 {
	if len(asPath) <= 1 {
		return slices.Clone(asPath)
	}

	normalized := make([]uint32, 0, len(asPath))
	for _, asn := range asPath {
		if len(normalized) > 0 && normalized[len(normalized)-1] == asn {
			continue
		}
		normalized = append(normalized, asn)
	}

	slices.Reverse(normalized)
	return normalized
}

func (v *Validator) Validate(route *Route) (result ValidationResult, err error) {
	if v == nil {
		return ValidationResult{
			State:  UnknownState,
			Reason: ValidationReasonValidatorNotInitialized,
		}, ASPAErrValidatorNotInitialized
	}
	if v.cfg == nil {
		return ValidationResult{
			State:  UnknownState,
			Reason: ValidationReasonValidatorNotInitialized,
		}, ASPAErrValidatorNotInitialized
	}
	validateStarted := time.Now()
	var normalizedASPath []uint32
	defer func() {
		duration := time.Since(validateStarted)
		v.recordValidationStats(result, err, duration)
		v.logValidationResult(route, result, err, duration, normalizedASPath)
	}()
	if route == nil {
		return ValidationResult{
			State:  InvalidState,
			Reason: ValidationReasonInvalidASPath,
		}, fmt.Errorf("route is nil")
	}
	if route.PathError != nil {
		return ValidationResult{
			State:  InvalidState,
			Reason: ValidationReasonInvalidASPath,
		}, fmt.Errorf("route has malformed AS path: %w", route.PathError)
	}
	// ASPA verification applies to eBGP sessions facing external ASes, where RFC 5065 section 5
	// makes any AS_CONFED_* segment a malformed AS_PATH, and AS_SET is Invalid for ASPA.
	for i, seg := range route.ASPath {
		var why string
		switch seg.Type {
		case commontypes.SegmentTypeSet:
			why = "AS_SET makes the AS path Invalid for ASPA verification"
		case commontypes.SegmentTypeConfedSequence, commontypes.SegmentTypeConfedSet:
			why = "confederation segments are a malformed AS_PATH from an external peer (RFC 5065 section 5)"
		default:
			continue
		}
		return ValidationResult{
			State:  InvalidState,
			Reason: ValidationReasonUnsupportedASPathSegment,
		}, fmt.Errorf("route has %s as segment %d of %d in AS path %s: %s", seg, i+1, len(route.ASPath), route.ASPath, why)
	}
	if route.PeerASN == 0 {
		return ValidationResult{
			State:  InvalidState,
			Reason: ValidationReasonInvalidASPath,
		}, fmt.Errorf("route has peer ASN 0")
	}
	peerASN := route.PeerASN
	asPath, err := route.ASPath.Collapsed()
	if err != nil {
		return ValidationResult{
			State:  InvalidState,
			Reason: ValidationReasonUnsupportedASPathSegment,
		}, err
	}
	if len(asPath) == 0 {
		return ValidationResult{
			State:  InvalidState,
			Reason: ValidationReasonInvalidASPath,
		}, fmt.Errorf("route has empty AS path")
	}
	if route.PathFlags.Has(commontypes.PathUnresolvedASTrans) {
		return ValidationResult{
			State:  UnknownState,
			Reason: ValidationReasonUnresolvedASTrans,
		}, nil
	}
	if v.cfg == nil || v.snapshotMgr == nil {
		return ValidationResult{
			State:  UnknownState,
			Reason: ValidationReasonValidatorNotInitialized,
		}, ASPAErrValidatorNotInitialized
	}
	if v.cfg.IsSyntheticSrc {
		if asPath[0] != uint32(v.cfg.SyntheticAS) {
			return ValidationResult{
				State:  InvalidState,
				Reason: ValidationReasonSyntheticASMissing,
			}, fmt.Errorf("route has AS path starting with %d, but synthetic AS is %d", asPath[0], v.cfg.SyntheticAS)
		}
		// Removing the synthetic AS from the AS path for validation purposes
		if len(asPath) == 1 {
			return ValidationResult{
				State:  InvalidState,
				Reason: ValidationReasonSyntheticASOnlyPath,
			}, fmt.Errorf("route has AS path with only synthetic AS %d, cannot validate", v.cfg.SyntheticAS)
		}
		asPath = asPath[1:]
		peerASN = asPath[0]
	}
	routeState := UnknownState
	routeRoleTuple := RouteRolesTuple{route.LocalRouteRole, route.PeerRouteRole}
	if routeRoleTuple.LocalRole == nil || routeRoleTuple.PeerRole == nil {
		// No explicit route role for either local or peer, try to get it from the reference store.
		if v.cfg.RouteRoleRef != nil {
			key, err := MakeRouteRoleReferenceKey(route.RouterIP.String(), route.PeerIP.String(), route.PeerASN)
			if err != nil {
				return ValidationResult{}, fmt.Errorf("failed to make route role reference key: %v", err)
			}
			if rrt, err := v.cfg.RouteRoleRef.GetEffectiveRouteRole(key); err == nil {
				if rrt != nil {
					routeRoleTuple = *rrt
				}
			}
		}
	}
	for i, asn := range asPath {
		if asn == 0 {
			return ValidationResult{
				State:  InvalidState,
				Reason: ValidationReasonInvalidASPath,
			}, fmt.Errorf("route has AS path with ASN 0 at position %d", i)
		}
	}
	if peerASN != asPath[0] {
		if routeRoleTuple.LocalRole != nil && routeRoleTuple.PeerRole != nil {
			if *routeRoleTuple.LocalRole != bgp.BGPRoleRSClient || *routeRoleTuple.PeerRole != bgp.BGPRoleRS {
				return ValidationResult{
					State:  InvalidState,
					Reason: ValidationReasonPeerASNMismatch,
				}, fmt.Errorf("route has peer ASN %d, but AS path starts with %d", peerASN, asPath[0])
			}
		} else {
			return ValidationResult{
				State:  InvalidState,
				Reason: ValidationReasonPeerASNMismatch,
			}, fmt.Errorf("route has peer ASN %d, but AS path starts with %d", peerASN, asPath[0])
		}
	}
	asPath = v.prepareASPath(asPath)
	normalizedASPath = asPath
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
		}, ASPAErrSnapshotUnavailable
	}
	maxUpRamp := len(asPath)
	minUpRamp := maxUpRamp
	upUnknownPairs := make([]ASPair, 0)
	upInvalidPairs := make([]ASPair, 0)
	for i := 0; i < len(asPath)-1; i++ {
		res, err := v.Authorized(asPath[i], asPath[i+1], snap.Store)
		if err != nil {
			return ValidationResult{}, fmt.Errorf("failed to check authorization for customer AS %d and provider AS %d: %v", asPath[i], asPath[i+1], err)
		}

		if res.State == NoAttestation && minUpRamp == maxUpRamp {
			minUpRamp = i + 1
		}

		if res.State == NotProviderPlus {
			if minUpRamp == maxUpRamp {
				minUpRamp = i + 1
			}
			maxUpRamp = i + 1
			upInvalidPairs = append(upInvalidPairs, ASPair{
				CustomerAS: asPath[i],
				ProviderAS: asPath[i+1],
			})
			break
		}
		switch res.State {
		case Authorized:
			// pair is proven customer -> provider

		case NoAttestation:
			upUnknownPairs = append(upUnknownPairs, ASPair{
				CustomerAS: asPath[i],
				ProviderAS: asPath[i+1],
			})

		case NotProviderPlus:
			upInvalidPairs = append(upInvalidPairs, ASPair{
				CustomerAS: asPath[i],
				ProviderAS: asPath[i+1],
			})
		}
	}
	maxDownRamp := len(asPath)
	minDownRamp := maxDownRamp
	downUnknownPairs := make([]ASPair, 0)
	downInvalidPairs := make([]ASPair, 0)
	for j := len(asPath) - 1; j > 0; j-- {
		res, err := v.Authorized(asPath[j], asPath[j-1], snap.Store)
		if err != nil {
			return ValidationResult{}, fmt.Errorf("failed to check authorization for customer AS %d and provider AS %d: %v", asPath[j], asPath[j-1], err)
		}
		rampLen := len(asPath) - j

		if res.State == NoAttestation && minDownRamp == maxDownRamp {
			minDownRamp = rampLen
		}

		if res.State == NotProviderPlus {
			if minDownRamp == maxDownRamp {
				minDownRamp = rampLen
			}
			maxDownRamp = rampLen
			downInvalidPairs = append(downInvalidPairs, ASPair{
				CustomerAS: asPath[j],
				ProviderAS: asPath[j-1],
			})
			break
		}
		switch res.State {
		case Authorized:
			// pair is proven customer -> provider

		case NoAttestation:
			downUnknownPairs = append(downUnknownPairs, ASPair{
				CustomerAS: asPath[j],
				ProviderAS: asPath[j-1],
			})

		case NotProviderPlus:
			downInvalidPairs = append(downInvalidPairs, ASPair{
				CustomerAS: asPath[j],
				ProviderAS: asPath[j-1],
			})
		}
	}
	if routeRoleTuple.LocalRole == nil || routeRoleTuple.PeerRole == nil {
		// Still no explicit route role for either local or peer, mark as unknown.
		routeState = UnknownState
	} else {
		switch {
		case *routeRoleTuple.LocalRole == bgp.BGPRoleCustomer && *routeRoleTuple.PeerRole == bgp.BGPRoleProvider:
			routeState = validateDownstream(len(asPath), minUpRamp, maxUpRamp, minDownRamp, maxDownRamp)
		case *routeRoleTuple.LocalRole == bgp.BGPRoleProvider && *routeRoleTuple.PeerRole == bgp.BGPRoleCustomer:
			routeState = validateUpstream(len(asPath), minUpRamp, maxUpRamp)
		case *routeRoleTuple.LocalRole == bgp.BGPRolePeer && *routeRoleTuple.PeerRole == bgp.BGPRolePeer:
			routeState = validateUpstream(len(asPath), minUpRamp, maxUpRamp)
		case *routeRoleTuple.LocalRole == bgp.BGPRoleRS && *routeRoleTuple.PeerRole == bgp.BGPRoleRSClient:
			routeState = validateUpstream(len(asPath), minUpRamp, maxUpRamp)
		case *routeRoleTuple.LocalRole == bgp.BGPRoleRSClient && *routeRoleTuple.PeerRole == bgp.BGPRoleRS:
			routeState = validateUpstream(len(asPath), minUpRamp, maxUpRamp)
		default:
			routeState = UnknownState
		}
	}
	upstreamState := validateUpstream(len(asPath), minUpRamp, maxUpRamp)
	downstreamState := validateDownstream(len(asPath), minUpRamp, maxUpRamp, minDownRamp, maxDownRamp)
	invalidPairs := selectedPairs(routeRoleTuple, upInvalidPairs, downInvalidPairs)
	unknownPairs := selectedPairs(routeRoleTuple, upUnknownPairs, downUnknownPairs)

	return ValidationResult{
		State:           routeState,
		UpstreamState:   upstreamState,
		DownstreamState: downstreamState,
		InvalidPairs:    invalidPairs,
		UnknownPairs:    unknownPairs,
		SnapshotState:   state,
		Reason:          validationReason(routeState, routeRoleTuple, upstreamState, downstreamState, invalidPairs, unknownPairs),
	}, nil
}

func (v *Validator) recordValidationStats(result ValidationResult, err error, duration time.Duration) {
	if v == nil {
		return
	}
	v.aspaValidateTotal.Add(1)
	switch result.State {
	case ValidState:
		v.aspaValidateValidTotal.Add(1)
	case InvalidState:
		v.aspaValidateInvalidTotal.Add(1)
	default:
		v.aspaValidateUnknownTotal.Add(1)
	}
	if err != nil {
		v.aspaValidateErrorTotal.Add(1)
	}
	v.recordValidationReason(result.Reason)
	updateMaxInt64(&v.aspaValidateDurationMaxMicroseconds, duration.Microseconds())
}

func (v *Validator) recordValidationReason(reason commontypes.ValidationReason) {
	if v == nil {
		return
	}
	switch reason {
	case ValidationReasonNotProviderPlus:
		v.aspaValidateReasonNotProviderPlusTotal.Add(1)
	case ValidationReasonNoAttestation:
		v.aspaValidateReasonNoAttestationTotal.Add(1)
	case ValidationReasonRoleRequired:
		v.aspaValidateReasonRoleRequiredTotal.Add(1)
	case ValidationReasonSnapshotUnavailable:
		v.aspaValidateReasonSnapshotUnavailableTotal.Add(1)
	}
}

func (v *Validator) effectivePeerASN(route *Route) uint32 {
	if v == nil || route == nil {
		return 0
	}
	if v.cfg != nil && v.cfg.IsSyntheticSrc {
		if asns := route.ASPath.ASNs(); len(asns) > 1 && asns[0] == uint32(v.cfg.SyntheticAS) {
			return asns[1]
		}
	}
	return route.PeerASN
}

func (v *Validator) effectiveASPath(route *Route) []uint32 {
	if v == nil || route == nil {
		return nil
	}
	asns := route.ASPath.ASNs()
	if v.cfg != nil && v.cfg.IsSyntheticSrc {
		if len(asns) > 1 && asns[0] == uint32(v.cfg.SyntheticAS) {
			return asns[1:]
		}
	}
	return asns
}

func (v *Validator) logValidationResult(route *Route, result ValidationResult, err error, duration time.Duration, normalizedASPath []uint32) {
	if v == nil {
		return
	}
	if result.State == ValidState {
		if v.cfg != nil && !v.cfg.LogValid {
			return
		}
		if !bool(glog.V(9)) {
			return
		}
	} else {
		if v.cfg != nil && !v.cfg.LogInvalid {
			return
		}
		if !bool(glog.V(5)) {
			return
		}
		if result.Reason == ValidationReasonNoAttestation || result.Reason == ValidationReasonRoleRequired {
			if !bool(glog.V(9)) {
				return
			}
		}
	}
	if route == nil {
		glog.Infof("ASPA validation result: state=%s reason=%s duration_us=%d err=%v", result.State.String(), result.Reason, duration.Microseconds(), err)
		return
	}
	glog.Infof("ASPA validation result: state=%s reason=%s prefix=%s/%d peer_asn=%d peer_ip=%s as_path=%v normalized_as_path=%v upstream_state=%s downstream_state=%s invalid_pairs=%v unknown_pairs=%v snapshot_state=%s duration_us=%d err=%v",
		result.State.String(), result.Reason, route.Prefix, route.PrefixLen, v.effectivePeerASN(route), route.PeerIP.String(), v.effectiveASPath(route), normalizedASPath,
		result.UpstreamState.String(), result.DownstreamState.String(), result.InvalidPairs, result.UnknownPairs, result.SnapshotState.String(), duration.Microseconds(), err)
}

func (v *Validator) Authorized(customerAS uint32, providerAS uint32, store *Store) (AuthorizationResult, error) {
	if store == nil {
		return AuthorizationResult{
			State: NoAttestation,
		}, fmt.Errorf("aspa store is nil")
	}
	if customerAS == 0 {
		return AuthorizationResult{
			State: NoAttestation,
		}, fmt.Errorf("customer AS is 0")
	}
	if providerAS == 0 {
		return AuthorizationResult{
			State: NoAttestation,
		}, fmt.Errorf("provider AS is 0")
	}
	if store.ProvidersByCustomer == nil {
		return AuthorizationResult{
			State: NoAttestation,
		}, fmt.Errorf("aspa store has no providers by customer entries")
	}
	providers, exists := store.ProvidersByCustomer[customerAS]
	if !exists {
		return AuthorizationResult{
			State: NoAttestation,
		}, nil
	}
	if _, authorized := providers[providerAS]; authorized {
		return AuthorizationResult{
			State: Authorized,
		}, nil
	}
	return AuthorizationResult{
		State: NotProviderPlus,
	}, nil
}

type ValidatorConfig struct {
	SnapshotConfig snapshot.SourceConfig
	IsSyntheticSrc bool
	SyntheticAS    int
	LogInvalid     bool
	LogValid       bool
	RouteRoleRef   RouteRoleReference
}

type AuthorizationResult struct {
	State AuthorizationState
}

type ASPAStats struct {
	ASPAValidateTotal                   int64 `json:"aspa_validate_total"`
	ASPAValidateValidTotal              int64 `json:"aspa_validate_valid_total"`
	ASPAValidateInvalidTotal            int64 `json:"aspa_validate_invalid_total"`
	ASPAValidateUnknownTotal            int64 `json:"aspa_validate_unknown_total"`
	ASPAValidateErrorTotal              int64 `json:"aspa_validate_error_total"`
	ASPAValidateDurationMaxMicroseconds int64 `json:"aspa_validate_duration_max_microseconds"`

	ASPAValidateReasonNotProviderPlusTotal     int64 `json:"aspa_validate_reason_not_provider_plus_total"`
	ASPAValidateReasonNoAttestationTotal       int64 `json:"aspa_validate_reason_no_attestation_total"`
	ASPAValidateReasonRoleRequiredTotal        int64 `json:"aspa_validate_reason_role_required_total"`
	ASPAValidateReasonSnapshotUnavailableTotal int64 `json:"aspa_validate_reason_snapshot_unavailable_total"`

	ASPASnapshotRecordsTotal                int64 `json:"aspa_snapshot_records_total"`
	ASPASnapshotCustomersTotal              int64 `json:"aspa_snapshot_customers_total"`
	ASPASnapshotProviderAuthorizationsTotal int64 `json:"aspa_snapshot_provider_authorizations_total"`
	ASPASnapshotAS0RecordsTotal             int64 `json:"aspa_snapshot_as0_records_total"`

	SnapshotStats snapshot.SnapshotStats `json:"snapshot_stats"`
}

func (v *Validator) GetASPAStats() ASPAStats {
	if v == nil {
		return ASPAStats{}
	}
	if v.snapshotMgr == nil {
		return ASPAStats{}
	}
	stats := v.snapshotMgr.GetStatsSnapshot()
	aspaStats := ASPAStats{
		ASPAValidateTotal:                   v.aspaValidateTotal.Load(),
		ASPAValidateValidTotal:              v.aspaValidateValidTotal.Load(),
		ASPAValidateInvalidTotal:            v.aspaValidateInvalidTotal.Load(),
		ASPAValidateUnknownTotal:            v.aspaValidateUnknownTotal.Load(),
		ASPAValidateErrorTotal:              v.aspaValidateErrorTotal.Load(),
		ASPAValidateDurationMaxMicroseconds: v.aspaValidateDurationMaxMicroseconds.Load(),

		ASPAValidateReasonNotProviderPlusTotal:     v.aspaValidateReasonNotProviderPlusTotal.Load(),
		ASPAValidateReasonNoAttestationTotal:       v.aspaValidateReasonNoAttestationTotal.Load(),
		ASPAValidateReasonRoleRequiredTotal:        v.aspaValidateReasonRoleRequiredTotal.Load(),
		ASPAValidateReasonSnapshotUnavailableTotal: v.aspaValidateReasonSnapshotUnavailableTotal.Load(),

		ASPASnapshotRecordsTotal:                v.aspaSnapshotRecordsTotal.Load(),
		ASPASnapshotCustomersTotal:              v.aspaSnapshotCustomersTotal.Load(),
		ASPASnapshotProviderAuthorizationsTotal: v.aspaSnapshotProviderAuthorizationsTotal.Load(),
		ASPASnapshotAS0RecordsTotal:             v.aspaSnapshotAS0RecordsTotal.Load(),
		SnapshotStats:                           stats,
	}

	currentSnapshot, state := v.snapshotMgr.Current()
	if state == snapshot.SnapshotFresh || state == snapshot.SnapshotStale {
		if currentSnapshot != nil && currentSnapshot.Store != nil {
			aspaStats.ASPASnapshotProviderAuthorizationsTotal = currentSnapshot.Store.ProviderAuthorizationsCount
			aspaStats.ASPASnapshotAS0RecordsTotal = currentSnapshot.Store.AS0RecordsCount
			aspaStats.ASPASnapshotRecordsTotal = currentSnapshot.Store.RecordsCount
			aspaStats.ASPASnapshotCustomersTotal = currentSnapshot.Store.CustomersCount
		}
	}

	return aspaStats
}

func (v *Validator) GetStatsJson() ([]byte, error) {
	stats := v.GetASPAStats()
	return json.Marshal(stats)
}

func countProviderAuthorizations(store *Store) int {
	if store == nil {
		return 0
	}
	total := 0
	for _, providers := range store.ProvidersByCustomer {
		total += len(providers)
	}

	return total
}

func countAS0Records(store *Store) int {
	if store == nil {
		return 0
	}
	total := 0
	for _, providers := range store.ProvidersByCustomer {
		if _, ok := providers[0]; ok && len(providers) == 1 {
			total++
		}
	}

	return total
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

func parseASN(asnStr string) (uint32, error) {
	asnStr = strings.TrimSpace(asnStr)
	if asnStr == "" {
		return 0, fmt.Errorf("ASN string is empty")
	}
	asnStr = strings.TrimPrefix(asnStr, "AS")
	asn, err := strconv.ParseUint(asnStr, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("failed to parse ASN %s: %v", asnStr, err)
	}
	return uint32(asn), nil
}

func validateUpstream(N, minUpRamp, maxUpRamp int) ValidationState {
	if maxUpRamp < N {
		return InvalidState
	}
	if minUpRamp < N {
		return UnknownState
	}
	return ValidState
}

func validateDownstream(N, minUpRamp, maxUpRamp, minDownRamp, maxDownRamp int) ValidationState {
	if maxUpRamp+maxDownRamp < N {
		return InvalidState
	}
	if minUpRamp+minDownRamp < N {
		return UnknownState
	}
	return ValidState
}

func selectedPairs(role RouteRolesTuple, upstreamPairs, downstreamPairs []ASPair) []ASPair {
	if role.LocalRole == nil || role.PeerRole == nil {
		return nil
	}
	switch {
	case *role.LocalRole == bgp.BGPRoleCustomer && *role.PeerRole == bgp.BGPRoleProvider:
		return downstreamPairs
	case *role.LocalRole == bgp.BGPRoleProvider && *role.PeerRole == bgp.BGPRoleCustomer:
		return upstreamPairs
	case *role.LocalRole == bgp.BGPRoleRS && *role.PeerRole == bgp.BGPRoleRSClient:
		return upstreamPairs
	case *role.LocalRole == bgp.BGPRolePeer && *role.PeerRole == bgp.BGPRolePeer:
		return upstreamPairs
	case *role.LocalRole == bgp.BGPRoleRSClient && *role.PeerRole == bgp.BGPRoleRS:
		return upstreamPairs
	default:
		return nil
	}
}

func validationReason(state ValidationState, role RouteRolesTuple, upstreamState, downstreamState ValidationState, invalidPairs, unknownPairs []ASPair) commontypes.ValidationReason {
	if role.LocalRole == nil || role.PeerRole == nil {
		return ValidationReasonUnknown
	}
	switch state {
	case ValidState:
		return ValidationReasonValid
	case InvalidState:
		if len(invalidPairs) > 0 {
			return ValidationReasonNotProviderPlus
		}
		return ValidationReasonInvalidASPath
	case UnknownState:
		if len(unknownPairs) > 0 {
			return ValidationReasonNoAttestation
		}
		if len(invalidPairs) > 0 {
			return ValidationReasonRoleRequired
		}
		return ValidationReasonUnknown
	default:
		return ValidationReasonUnknown
	}
}
