package aspa

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp-route-validator/pkg/snapshot"
	"github.com/sbezverk/gobmp/pkg/bgp"
)

// seqPath builds an effective AS path made of a single AS_SEQUENCE.
func seqPath(asns ...uint32) commontypes.ASPath {
	if len(asns) == 0 {
		return commontypes.ASPath{}
	}
	return commontypes.ASPath{{Type: commontypes.SegmentTypeSequence, ASNs: asns}}
}

func TestDecodeValidASPAsBuildsUnionStore(t *testing.T) {
	f, err := os.Open(fixturePath(t, "valid_aspas.json"))
	if err != nil {
		t.Fatalf("failed to open fixture: %v", err)
	}
	defer f.Close()

	v := &Validator{}
	store, meta, err := v.Decode(context.Background(), f)
	if err != nil {
		t.Fatalf("Decode() error=%v", err)
	}

	if meta.EntriesCount != 6 {
		t.Fatalf("metadata entries=%d, want 6 raw ASPA records", meta.EntriesCount)
	}
	if store.EntriesCount != 5 {
		t.Fatalf("store entries=%d, want 5 unique customers", store.EntriesCount)
	}
	if err := v.Check(context.Background(), store); err != nil {
		t.Fatalf("Check() error=%v", err)
	}

	for _, provider := range []uint32{65050, 65051, 65052} {
		if _, ok := store.ProvidersByCustomer[65005][provider]; !ok {
			t.Fatalf("customer 65005 missing union provider %d", provider)
		}
	}
	if _, ok := store.ProvidersByCustomer[65004][0]; !ok {
		t.Fatal("customer 65004 missing AS0 provider marker")
	}
}

func TestDecodeNormalizesASZeroAfterUnion(t *testing.T) {
	tests := []struct {
		name                       string
		records                    []ASPA
		wantProviders              []uint32
		wantAS0                    bool
		wantAuthorization          AuthorizationState
		wantProviderAuthorizations int
		wantAS0Records             int
	}{
		{
			name: "AS0 before nonzero providers",
			records: []ASPA{
				{Customer: "AS65010", Providers: []string{"AS0"}, TA: "test"},
				{Customer: "AS65010", Providers: []string{"AS65020", "AS65021"}, TA: "test"},
			},
			wantProviders:              []uint32{65020, 65021},
			wantAuthorization:          Authorized,
			wantProviderAuthorizations: 2,
		},
		{
			name: "AS0 after nonzero providers",
			records: []ASPA{
				{Customer: "AS65010", Providers: []string{"AS65020", "AS65021"}, TA: "test"},
				{Customer: "AS65010", Providers: []string{"AS0"}, TA: "test"},
			},
			wantProviders:              []uint32{65020, 65021},
			wantAuthorization:          Authorized,
			wantProviderAuthorizations: 2,
		},
		{
			name: "duplicate AS0-only records",
			records: []ASPA{
				{Customer: "AS65010", Providers: []string{"AS0"}, TA: "test"},
				{Customer: "AS65010", Providers: []string{"AS0"}, TA: "test"},
			},
			wantProviders:              []uint32{0},
			wantAS0:                    true,
			wantAuthorization:          NotProviderPlus,
			wantProviderAuthorizations: 1,
			wantAS0Records:             1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Now().UTC().Truncate(time.Second)
			payload, err := json.Marshal(ASPATable{
				Metadata: Metadata{
					Generated:     now.Unix(),
					GeneratedTime: now.Format(time.RFC3339),
				},
				ASPAs: tt.records,
			})
			if err != nil {
				t.Fatalf("failed to marshal ASPA table: %v", err)
			}

			v := &Validator{}
			store, meta, err := v.Decode(context.Background(), bytes.NewReader(payload))
			if err != nil {
				t.Fatalf("Decode() error=%v", err)
			}
			if err := v.Check(context.Background(), store); err != nil {
				t.Fatalf("Check() error=%v", err)
			}

			if meta.EntriesCount != len(tt.records) {
				t.Fatalf("metadata entries=%d, want %d raw ASPA records", meta.EntriesCount, len(tt.records))
			}
			if store.EntriesCount != 1 {
				t.Fatalf("store entries=%d, want 1 unique customer", store.EntriesCount)
			}

			providers := store.ProvidersByCustomer[65010]
			if len(providers) != len(tt.wantProviders) {
				t.Fatalf("providers=%v, want %v", providers, tt.wantProviders)
			}
			for _, provider := range tt.wantProviders {
				if _, ok := providers[provider]; !ok {
					t.Fatalf("providers=%v, missing AS%d", providers, provider)
				}
			}
			_, hasAS0 := providers[0]
			if hasAS0 != tt.wantAS0 {
				t.Fatalf("AS0 present=%t, want %t; providers=%v", hasAS0, tt.wantAS0, providers)
			}

			authorization, err := v.Authorized(65010, 65020, store)
			if err != nil {
				t.Fatalf("Authorized() error=%v", err)
			}
			if authorization.State != tt.wantAuthorization {
				t.Fatalf("Authorized()=%v, want %v", authorization.State, tt.wantAuthorization)
			}
			missingProvider, err := v.Authorized(65010, 65099, store)
			if err != nil {
				t.Fatalf("Authorized() for missing provider error=%v", err)
			}
			if missingProvider.State != NotProviderPlus {
				t.Fatalf("Authorized() for missing provider=%v, want %v", missingProvider.State, NotProviderPlus)
			}

			if got := countProviderAuthorizations(store); got != tt.wantProviderAuthorizations {
				t.Fatalf("provider authorizations=%d, want %d", got, tt.wantProviderAuthorizations)
			}
			if got := countAS0Records(store); got != tt.wantAS0Records {
				t.Fatalf("AS0 records=%d, want %d", got, tt.wantAS0Records)
			}
			if got := store.RecordsCount; got != int64(len(tt.records)) {
				t.Fatalf("store record count=%d, want %d", got, len(tt.records))
			}
			if got := store.CustomersCount; got != 1 {
				t.Fatalf("store customer count=%d, want 1", got)
			}
			if got := store.ProviderAuthorizationsCount; got != int64(tt.wantProviderAuthorizations) {
				t.Fatalf("store provider authorization count=%d, want %d", got, tt.wantProviderAuthorizations)
			}
			if got := store.AS0RecordsCount; got != int64(tt.wantAS0Records) {
				t.Fatalf("store AS0 record count=%d, want %d", got, tt.wantAS0Records)
			}
		})
	}
}

func TestGetASPAStatsUsesInstalledSnapshotCounts(t *testing.T) {
	records := []ASPA{
		{Customer: "AS65000", Providers: []string{"AS65010", "AS65011"}, TA: "test"},
		{Customer: "AS65000", Providers: []string{"AS65012"}, TA: "test"},
		{Customer: "AS65001", Providers: []string{"AS0"}, TA: "test"},
	}

	tests := []struct {
		name       string
		staleAfter time.Duration
		wantState  snapshot.SnapshotState
	}{
		{
			name:       "fresh snapshot",
			staleAfter: time.Hour,
			wantState:  snapshot.SnapshotFresh,
		},
		{
			name:       "stale snapshot",
			staleAfter: 10 * time.Millisecond,
			wantState:  snapshot.SnapshotStale,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := newFileBackedValidatorWithStaleAfter(t, false, 0, records, tt.staleAfter)
			waitForSnapshotState(t, v, tt.wantState)

			stats := v.GetASPAStats()
			if stats.SnapshotStats.SnapshotState != tt.wantState.String() {
				t.Fatalf("snapshot state=%q, want %q", stats.SnapshotStats.SnapshotState, tt.wantState.String())
			}
			if stats.ASPASnapshotRecordsTotal != 3 {
				t.Fatalf("snapshot records=%d, want 3", stats.ASPASnapshotRecordsTotal)
			}
			if stats.ASPASnapshotCustomersTotal != 2 {
				t.Fatalf("snapshot customers=%d, want 2", stats.ASPASnapshotCustomersTotal)
			}
			if stats.ASPASnapshotProviderAuthorizationsTotal != 4 {
				t.Fatalf("snapshot provider authorizations=%d, want 4", stats.ASPASnapshotProviderAuthorizationsTotal)
			}
			if stats.ASPASnapshotAS0RecordsTotal != 1 {
				t.Fatalf("snapshot AS0 records=%d, want 1", stats.ASPASnapshotAS0RecordsTotal)
			}
		})
	}
}

func TestCheckRejectsUnnormalizedASZeroStoreWithoutMutation(t *testing.T) {
	store := &Store{
		ProvidersByCustomer: map[uint32]providerSet{
			65010: {0: {}, 65020: {}},
		},
		EntriesCount: 1,
	}

	if err := (&Validator{}).Check(context.Background(), store); err == nil {
		t.Fatal("Check() succeeded, want AS0 mixed-provider invariant error")
	}
	if _, ok := store.ProvidersByCustomer[65010][0]; !ok {
		t.Fatal("Check() mutated the store by removing AS0")
	}
}

func TestDecodeRejectsInvalidFixtures(t *testing.T) {
	tests := []string{
		"malformed_asn.json",
		"empty_provider_list.json",
		"customer_in_providers.json",
	}

	for _, name := range tests {
		t.Run(name, func(t *testing.T) {
			f, err := os.Open(fixturePath(t, name))
			if err != nil {
				t.Fatalf("failed to open fixture: %v", err)
			}
			defer f.Close()

			if _, _, err := (&Validator{}).Decode(context.Background(), f); err == nil {
				t.Fatal("Decode() succeeded, want semantic validation error")
			}
		})
	}
}

func TestDecodeIgnoresASZeroAlongsideProviders(t *testing.T) {
	f, err := os.Open(fixturePath(t, "provider_as0_mixed.json"))
	if err != nil {
		t.Fatalf("failed to open fixture: %v", err)
	}
	defer f.Close()

	store, _, err := (&Validator{}).Decode(context.Background(), f)
	if err != nil {
		t.Fatalf("Decode() error=%v", err)
	}
	if err := (&Validator{}).Check(context.Background(), store); err != nil {
		t.Fatalf("Check() error=%v", err)
	}

	providers := store.ProvidersByCustomer[65009]
	if _, ok := providers[0]; ok {
		t.Fatalf("providers=%v, AS0 should be removed when nonzero providers exist", providers)
	}
	if _, ok := providers[65090]; !ok {
		t.Fatalf("providers=%v, missing AS65090", providers)
	}
}

func TestPrepareASPathCompressesOnlyConsecutivePrepends(t *testing.T) {
	v := &Validator{}
	got := v.prepareASPath([]uint32{65020, 65020, 65010, 65001, 65010, 65010, 65000})
	want := []uint32{65000, 65010, 65001, 65010, 65020}

	if !equalUint32s(got, want) {
		t.Fatalf("prepareASPath()=%v, want %v", got, want)
	}
}

func TestAuthorizedStates(t *testing.T) {
	store := &Store{
		ProvidersByCustomer: map[uint32]providerSet{
			65000: {65010: {}},
			65001: {0: {}},
		},
		EntriesCount: 2,
	}
	v := &Validator{}

	tests := []struct {
		name       string
		customerAS uint32
		providerAS uint32
		want       AuthorizationState
	}{
		{
			name:       "authorized provider",
			customerAS: 65000,
			providerAS: 65010,
			want:       Authorized,
		},
		{
			name:       "missing customer",
			customerAS: 65099,
			providerAS: 65010,
			want:       NoAttestation,
		},
		{
			name:       "present customer missing provider",
			customerAS: 65000,
			providerAS: 65020,
			want:       NotProviderPlus,
		},
		{
			name:       "AS0 ASPA denies nonzero provider",
			customerAS: 65001,
			providerAS: 65010,
			want:       NotProviderPlus,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := v.Authorized(tt.customerAS, tt.providerAS, store)
			if err != nil {
				t.Fatalf("Authorized() error=%v", err)
			}
			if got.State != tt.want {
				t.Fatalf("Authorized()=%v, want %v", got.State, tt.want)
			}
		})
	}
}

// ASPA applies to eBGP sessions facing external ASes: AS_SET is Invalid (ASPA verification draft)
// and any AS_CONFED_* segment is a malformed AS_PATH (RFC 5065 section 5).
func TestValidateRejectsASSetAndConfederationSegments(t *testing.T) {
	v := newFileBackedValidator(t, false, 0, []ASPA{
		{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
	})
	sequence := func(asns ...uint32) commontypes.Seg {
		return commontypes.Seg{Type: commontypes.SegmentTypeSequence, ASNs: asns}
	}
	tests := []struct {
		name        string
		path        commontypes.ASPath
		wantSegment string
	}{
		{"AS_SET", commontypes.ASPath{sequence(65020), {Type: commontypes.SegmentTypeSet, ASNs: []uint32{65010, 65000}}}, "AS_SET(65010, 65000) as segment 2 of 2"},
		{"leading AS_CONFED_SET", commontypes.ASPath{{Type: commontypes.SegmentTypeConfedSet, ASNs: []uint32{64513}}, sequence(65020, 65010, 65000)}, "AS_CONFED_SET(64513) as segment 1 of 2"},
		{"leading AS_CONFED_SEQUENCE", commontypes.ASPath{{Type: commontypes.SegmentTypeConfedSequence, ASNs: []uint32{64512}}, sequence(65020, 65010, 65000)}, "AS_CONFED_SEQUENCE(64512) as segment 1 of 2"},
		{"interleaved AS_CONFED_SEQUENCE", commontypes.ASPath{sequence(65020), {Type: commontypes.SegmentTypeConfedSequence, ASNs: []uint32{64512}}, sequence(65010, 65000)}, "AS_CONFED_SEQUENCE(64512) as segment 2 of 3"},
		{"trailing AS_CONFED_SEQUENCE", commontypes.ASPath{sequence(65020, 65010, 65000), {Type: commontypes.SegmentTypeConfedSequence, ASNs: []uint32{64512}}}, "AS_CONFED_SEQUENCE(64512) as segment 2 of 2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := v.Validate(&Route{PeerASN: 65020, ASPath: tt.path})
			if err == nil {
				t.Fatal("Validate() succeeded, want unsupported segment error")
			}
			if got.State != InvalidState {
				t.Fatalf("Validate() state=%s, want invalid", got.State)
			}
			if got.Reason != ValidationReasonUnsupportedASPathSegment {
				t.Fatalf("Validate() reason=%q, want %q", got.Reason, ValidationReasonUnsupportedASPathSegment)
			}
			if !strings.Contains(err.Error(), tt.wantSegment) {
				t.Fatalf("Validate() error=%q, want it to name the segment %q", err, tt.wantSegment)
			}
			if !strings.Contains(err.Error(), tt.path.String()) {
				t.Fatalf("Validate() error=%q, want it to include the AS path %q", err, tt.path)
			}
		})
	}
}

func TestValidateReportsUninitializedValidator(t *testing.T) {
	got, err := (&Validator{}).Validate(&Route{
		PeerASN: 65020,
		ASPath:  seqPath(65020, 65010, 65000),
	})
	if err == nil {
		t.Fatal("Validate() succeeded, want validator initialization error")
	}
	if got.State != UnknownState {
		t.Fatalf("Validate() state=%s, want unknown", got.State)
	}
	if got.Reason != ValidationReasonValidatorNotInitialized {
		t.Fatalf("Validate() reason=%q, want %q", got.Reason, ValidationReasonValidatorNotInitialized)
	}
}

func TestValidateProviderCustomerRoleStatesAndReasons(t *testing.T) {
	tests := []struct {
		name         string
		records      []ASPA
		wantState    ValidationState
		wantReason   commontypes.ValidationReason
		wantInvalid  []ASPair
		wantUnknown  []ASPair
		wantUpstream ValidationState
	}{
		{
			name: "valid upstream path",
			records: []ASPA{
				{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
				{Customer: "AS65010", Providers: []string{"AS65020"}, TA: "test"},
			},
			wantState:    ValidState,
			wantReason:   ValidationReasonValid,
			wantUpstream: ValidState,
		},
		{
			name: "missing attestation is unknown",
			records: []ASPA{
				{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
			},
			wantState:    UnknownState,
			wantReason:   ValidationReasonNoAttestation,
			wantUnknown:  []ASPair{{CustomerAS: 65010, ProviderAS: 65020}},
			wantUpstream: UnknownState,
		},
		{
			name: "negative attestation is invalid",
			records: []ASPA{
				{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
				{Customer: "AS65010", Providers: []string{"AS65099"}, TA: "test"},
			},
			wantState:    InvalidState,
			wantReason:   ValidationReasonNotProviderPlus,
			wantInvalid:  []ASPair{{CustomerAS: 65010, ProviderAS: 65020}},
			wantUpstream: InvalidState,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := newFileBackedValidator(t, false, 0, tt.records)
			got, err := v.Validate(&Route{
				PeerASN:        65020,
				ASPath:         seqPath(65020, 65010, 65000),
				LocalRouteRole: rolePointer(bgp.BGPRoleProvider),
				PeerRouteRole:  rolePointer(bgp.BGPRoleCustomer),
			})
			if err != nil {
				t.Fatalf("Validate() error=%v", err)
			}
			assertValidationResult(t, got, tt.wantState, tt.wantReason, tt.wantInvalid, tt.wantUnknown)
			if got.UpstreamState != tt.wantUpstream {
				t.Fatalf("UpstreamState=%s, want %s", got.UpstreamState, tt.wantUpstream)
			}
		})
	}
}

func TestValidateRolePairsSelectExpectedDirection(t *testing.T) {
	records := []ASPA{
		{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
		{Customer: "AS65010", Providers: []string{"AS65000"}, TA: "test"},
		{Customer: "AS65020", Providers: []string{"AS65010"}, TA: "test"},
	}
	upstreamInvalidPair := []ASPair{{CustomerAS: 65010, ProviderAS: 65020}}
	tests := []struct {
		name       string
		localRole  bgp.BGPRole
		peerRole   bgp.BGPRole
		wantState  ValidationState
		wantReason commontypes.ValidationReason
		wantPairs  []ASPair
	}{
		{"customer to provider uses downstream", bgp.BGPRoleCustomer, bgp.BGPRoleProvider, ValidState, ValidationReasonValid, nil},
		{"provider to customer uses upstream", bgp.BGPRoleProvider, bgp.BGPRoleCustomer, InvalidState, ValidationReasonNotProviderPlus, upstreamInvalidPair},
		{"peer pair uses upstream", bgp.BGPRolePeer, bgp.BGPRolePeer, InvalidState, ValidationReasonNotProviderPlus, upstreamInvalidPair},
		{"route server to client uses upstream", bgp.BGPRoleRS, bgp.BGPRoleRSClient, InvalidState, ValidationReasonNotProviderPlus, upstreamInvalidPair},
		{"route server client to server uses upstream", bgp.BGPRoleRSClient, bgp.BGPRoleRS, InvalidState, ValidationReasonNotProviderPlus, upstreamInvalidPair},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := newFileBackedValidator(t, false, 0, records)
			got, err := v.Validate(&Route{
				PeerASN:        65020,
				ASPath:         seqPath(65020, 65010, 65000),
				LocalRouteRole: rolePointer(tt.localRole),
				PeerRouteRole:  rolePointer(tt.peerRole),
			})
			if err != nil {
				t.Fatalf("Validate() error=%v", err)
			}
			assertValidationResult(t, got, tt.wantState, tt.wantReason, tt.wantPairs, nil)
			if got.UpstreamState != InvalidState || got.DownstreamState != ValidState {
				t.Fatalf("diagnostic states=(%s,%s), want (invalid,valid)", got.UpstreamState, got.DownstreamState)
			}
		})
	}
}

func TestValidateTransparentRouteServerClientAllowsPeerASMismatch(t *testing.T) {
	roleRef, err := NewRouteRoleReference(&RouteRolesConfig{
		Entries: []RouteRoleEntry{{
			RouterIP:       "192.0.2.1",
			PeerIP:         "192.0.2.2",
			PeerASN:        65000,
			LocalRouteRole: "routeserverclient",
			PeerRouteRole:  "routeserver",
		}},
	})
	if err != nil {
		t.Fatalf("NewRouteRoleReference() error=%v", err)
	}
	v := newFileBackedValidatorWithRouteRoleRef(t, false, 0, []ASPA{
		{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
		{Customer: "AS65010", Providers: []string{"AS65020"}, TA: "test"},
	}, roleRef)

	got, err := v.Validate(&Route{
		PeerASN:  65000,
		RouterIP: netip.MustParseAddr("192.0.2.1"),
		PeerIP:   netip.MustParseAddr("192.0.2.2"),
		ASPath:   seqPath(65020, 65010, 65000),
	})
	if err != nil {
		t.Fatalf("Validate() error=%v", err)
	}
	assertValidationResult(t, got, ValidState, ValidationReasonValid, nil, nil)
}

func TestValidatePeerASMismatchRequiresTransparentRouteServerClientPair(t *testing.T) {
	records := []ASPA{
		{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
		{Customer: "AS65010", Providers: []string{"AS65020"}, TA: "test"},
	}
	tests := []struct {
		name      string
		localRole bgp.BGPRole
		peerRole  bgp.BGPRole
	}{
		{name: "ordinary provider session", localRole: bgp.BGPRoleProvider, peerRole: bgp.BGPRoleCustomer},
		{name: "route server receiving from its client", localRole: bgp.BGPRoleRS, peerRole: bgp.BGPRoleRSClient},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := newFileBackedValidator(t, false, 0, records)
			got, err := v.Validate(&Route{
				PeerASN:        65000,
				ASPath:         seqPath(65020, 65010, 65000),
				LocalRouteRole: rolePointer(tt.localRole),
				PeerRouteRole:  rolePointer(tt.peerRole),
			})
			if err == nil {
				t.Fatal("Validate() error=nil, want peer-AS mismatch error")
			}
			if got.State != InvalidState || got.Reason != ValidationReasonPeerASNMismatch {
				t.Fatalf("Validate() = %s/%q, want invalid/%q", got.State, got.Reason, ValidationReasonPeerASNMismatch)
			}
		})
	}
}

func TestValidateMessageRolesTakePrecedenceOverYAML(t *testing.T) {
	roleRef, err := NewRouteRoleReference(&RouteRolesConfig{
		Entries: []RouteRoleEntry{{
			RouterIP:       "192.0.2.1",
			PeerIP:         "192.0.2.2",
			PeerASN:        65020,
			LocalRouteRole: "customer",
			PeerRouteRole:  "provider",
		}},
	})
	if err != nil {
		t.Fatalf("NewRouteRoleReference() error=%v", err)
	}
	records := []ASPA{
		{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
		{Customer: "AS65010", Providers: []string{"AS65000"}, TA: "test"},
		{Customer: "AS65020", Providers: []string{"AS65010"}, TA: "test"},
	}
	v := newFileBackedValidatorWithRouteRoleRef(t, false, 0, records, roleRef)

	got, err := v.Validate(&Route{
		PeerASN:        65020,
		RouterIP:       netip.MustParseAddr("192.0.2.1"),
		PeerIP:         netip.MustParseAddr("192.0.2.2"),
		ASPath:         seqPath(65020, 65010, 65000),
		LocalRouteRole: rolePointer(bgp.BGPRoleProvider),
		PeerRouteRole:  rolePointer(bgp.BGPRoleCustomer),
	})
	if err != nil {
		t.Fatalf("Validate() error=%v", err)
	}
	assertValidationResult(t, got, InvalidState, ValidationReasonNotProviderPlus, []ASPair{{CustomerAS: 65010, ProviderAS: 65020}}, nil)
}

func TestValidateUnknownWhenYAMLRoleLookupMisses(t *testing.T) {
	roleRef, err := NewRouteRoleReference(&RouteRolesConfig{
		Entries: []RouteRoleEntry{{
			RouterIP:       "192.0.2.1",
			PeerIP:         "192.0.2.2",
			PeerASN:        65020,
			LocalRouteRole: "provider",
			PeerRouteRole:  "customer",
		}},
	})
	if err != nil {
		t.Fatalf("NewRouteRoleReference() error=%v", err)
	}
	records := []ASPA{
		{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
		{Customer: "AS65010", Providers: []string{"AS65000"}, TA: "test"},
		{Customer: "AS65020", Providers: []string{"AS65010"}, TA: "test"},
	}
	v := newFileBackedValidatorWithRouteRoleRef(t, false, 0, records, roleRef)

	got, err := v.Validate(&Route{
		PeerASN:  65020,
		RouterIP: netip.MustParseAddr("192.0.2.3"),
		PeerIP:   netip.MustParseAddr("192.0.2.4"),
		ASPath:   seqPath(65020, 65010, 65000),
	})
	if err != nil {
		t.Fatalf("Validate() error=%v", err)
	}
	assertValidationResult(t, got, UnknownState, ValidationReasonUnknown, nil, nil)
}

func TestValidateUsesYAMLRolesWhenMessageRolesAreMissing(t *testing.T) {
	roleRef, err := NewRouteRoleReference(&RouteRolesConfig{
		Entries: []RouteRoleEntry{{
			RouterIP:       "192.0.2.1",
			PeerIP:         "192.0.2.2",
			PeerASN:        65020,
			LocalRouteRole: "provider",
			PeerRouteRole:  "customer",
		}},
	})
	if err != nil {
		t.Fatalf("NewRouteRoleReference() error=%v", err)
	}
	records := []ASPA{
		{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
		{Customer: "AS65010", Providers: []string{"AS65000"}, TA: "test"},
		{Customer: "AS65020", Providers: []string{"AS65010"}, TA: "test"},
	}
	v := newFileBackedValidatorWithRouteRoleRef(t, false, 0, records, roleRef)

	got, err := v.Validate(&Route{
		PeerASN:  65020,
		RouterIP: netip.MustParseAddr("192.0.2.1"),
		PeerIP:   netip.MustParseAddr("192.0.2.2"),
		ASPath:   seqPath(65020, 65010, 65000),
	})
	if err != nil {
		t.Fatalf("Validate() error=%v", err)
	}
	assertValidationResult(t, got, InvalidState, ValidationReasonNotProviderPlus, []ASPair{{CustomerAS: 65010, ProviderAS: 65020}}, nil)
}

func TestValidateUnknownWhenRouteRolesAreUnavailable(t *testing.T) {
	v := newFileBackedValidator(t, false, 0, []ASPA{
		{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
	})

	got, err := v.Validate(&Route{
		PeerASN: 65020,
		ASPath:  seqPath(65020, 65010, 65000),
	})
	if err != nil {
		t.Fatalf("Validate() error=%v", err)
	}
	assertValidationResult(t, got, UnknownState, ValidationReasonUnknown, nil, nil)
}

func TestValidateSyntheticSourceStripsLeftASN(t *testing.T) {
	v := newFileBackedValidator(t, true, 50123, []ASPA{
		{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
		{Customer: "AS65010", Providers: []string{"AS65020"}, TA: "test"},
	})

	got, err := v.Validate(&Route{
		PeerASN:        50123,
		ASPath:         seqPath(50123, 65020, 65010, 65000),
		LocalRouteRole: rolePointer(bgp.BGPRoleProvider),
		PeerRouteRole:  rolePointer(bgp.BGPRoleCustomer),
	})
	if err != nil {
		t.Fatalf("Validate() error=%v", err)
	}
	assertValidationResult(t, got, ValidState, ValidationReasonValid, nil, nil)
}

func TestValidateMalformedPathReasons(t *testing.T) {
	v := newFileBackedValidator(t, true, 50123, []ASPA{
		{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
	})

	tests := []struct {
		name       string
		route      *Route
		wantReason commontypes.ValidationReason
	}{
		{
			name:       "empty path",
			route:      &Route{PeerASN: 65010},
			wantReason: ValidationReasonInvalidASPath,
		},
		{
			name:       "synthetic AS missing",
			route:      &Route{PeerASN: 65010, ASPath: seqPath(65010, 65000)},
			wantReason: ValidationReasonSyntheticASMissing,
		},
		{
			name:       "synthetic AS only",
			route:      &Route{PeerASN: 50123, ASPath: seqPath(50123)},
			wantReason: ValidationReasonSyntheticASOnlyPath,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := v.Validate(tt.route)
			if err == nil {
				t.Fatal("Validate() succeeded, want error")
			}
			if got.State != InvalidState {
				t.Fatalf("Validate() state=%s, want invalid", got.State)
			}
			if got.Reason != tt.wantReason {
				t.Fatalf("Validate() reason=%q, want %q", got.Reason, tt.wantReason)
			}
		})
	}
}

func assertValidationResult(t *testing.T, got ValidationResult, wantState ValidationState, wantReason commontypes.ValidationReason, wantInvalid, wantUnknown []ASPair) {
	t.Helper()

	if got.State != wantState {
		t.Fatalf("Validate() state=%s, want %s", got.State, wantState)
	}
	if got.Reason != wantReason {
		t.Fatalf("Validate() reason=%q, want %q", got.Reason, wantReason)
	}
	if !equalASPairs(got.InvalidPairs, wantInvalid) {
		t.Fatalf("Validate() invalid pairs=%v, want %v", got.InvalidPairs, wantInvalid)
	}
	if !equalASPairs(got.UnknownPairs, wantUnknown) {
		t.Fatalf("Validate() unknown pairs=%v, want %v", got.UnknownPairs, wantUnknown)
	}
	if got.SnapshotState != snapshot.SnapshotFresh {
		t.Fatalf("Validate() snapshot state=%s, want fresh", got.SnapshotState)
	}
}

func equalASPairs(a, b []ASPair) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}

	return true
}

func equalUint32s(a, b []uint32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}

	return true
}

func newFileBackedValidator(t *testing.T, synthetic bool, syntheticAS int, records []ASPA) *Validator {
	t.Helper()
	return newFileBackedValidatorWithStaleAfter(t, synthetic, syntheticAS, records, time.Hour)
}

func newFileBackedValidatorWithStaleAfter(t *testing.T, synthetic bool, syntheticAS int, records []ASPA, staleAfter time.Duration) *Validator {
	t.Helper()
	return newFileBackedValidatorWithRouteRoleRefAndStaleAfter(t, synthetic, syntheticAS, records, nil, staleAfter)
}

func newFileBackedValidatorWithRouteRoleRef(t *testing.T, synthetic bool, syntheticAS int, records []ASPA, routeRoleRef RouteRoleReference) *Validator {
	t.Helper()
	return newFileBackedValidatorWithRouteRoleRefAndStaleAfter(t, synthetic, syntheticAS, records, routeRoleRef, time.Hour)
}

func newFileBackedValidatorWithRouteRoleRefAndStaleAfter(t *testing.T, synthetic bool, syntheticAS int, records []ASPA, routeRoleRef RouteRoleReference, staleAfter time.Duration) *Validator {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	v, err := NewValidator(ctx, &ValidatorConfig{
		SnapshotConfig: snapshot.SourceConfig{
			Name:              "aspa-test",
			SourceType:        "file",
			SourceFormat:      "json",
			SourceFile:        writeASPAFile(t, records),
			LoadRetryInterval: 10 * time.Millisecond,
			RefreshInterval:   time.Hour,
			StaleAfter:        staleAfter,
			ExpireAfter:       24 * time.Hour,
			RequireInitial:    true,
		},
		IsSyntheticSrc: synthetic,
		SyntheticAS:    syntheticAS,
		RouteRoleRef:   routeRoleRef,
	}, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}
	waitForSnapshot(t, v)

	return v
}

func rolePointer(role bgp.BGPRole) *bgp.BGPRole {
	return &role
}

func waitForSnapshotState(t *testing.T, v *Validator, want snapshot.SnapshotState) {
	t.Helper()

	deadline := time.After(2 * time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

	for {
		_, state := v.snapshotMgr.Current()
		if state == want {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("snapshot state=%s, want %s", state, want)
		case <-ticker.C:
		}
	}
}

func waitForSnapshot(t *testing.T, v *Validator) {
	t.Helper()

	deadline := time.After(2 * time.Second)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for {
		snap, state := v.snapshotMgr.Current()
		if snap != nil && snap.Store != nil && state != snapshot.SnapshotUnavailable {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("snapshot was not loaded, last state=%s", state)
		case <-ticker.C:
		}
	}
}

func writeASPAFile(t *testing.T, records []ASPA) string {
	t.Helper()

	now := time.Now().UTC()
	payload, err := json.MarshalIndent(ASPATable{
		Metadata: Metadata{
			Generated:     now.Unix(),
			GeneratedTime: now.Format(time.RFC3339),
		},
		ASPAs: records,
	}, "", "  ")
	if err != nil {
		t.Fatalf("failed to marshal ASPA fixture: %v", err)
	}

	path := filepath.Join(t.TempDir(), "aspas.json")
	if err := os.WriteFile(path, payload, 0644); err != nil {
		t.Fatalf("failed to write ASPA fixture: %v", err)
	}

	return path
}

func fixturePath(t *testing.T, name string) string {
	t.Helper()

	candidates := []string{
		filepath.Join("testdata", name),
		filepath.Join("pkg", "aspa", "testdata", name),
	}
	for _, candidate := range candidates {
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}

	t.Fatalf("fixture %q not found in candidates %v", name, candidates)
	return ""
}

func TestValidateUsesEffectivePath(t *testing.T) {
	v := newFileBackedValidator(t, false, 0, []ASPA{
		{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"},
		{Customer: "AS65010", Providers: []string{"AS65020"}, TA: "test"},
	})
	roles := func(r *Route) *Route {
		r.LocalRouteRole = rolePointer(bgp.BGPRoleProvider)
		r.PeerRouteRole = rolePointer(bgp.BGPRoleCustomer)
		return r
	}

	t.Run("prepends are collapsed across segments", func(t *testing.T) {
		got, err := v.Validate(roles(&Route{
			PeerASN: 65020,
			ASPath: commontypes.ASPath{
				{Type: commontypes.SegmentTypeSequence, ASNs: []uint32{65020, 65020, 65010}},
				{Type: commontypes.SegmentTypeSequence, ASNs: []uint32{65010, 65000, 65000}},
			},
		}))
		if err != nil {
			t.Fatalf("Validate() error=%v", err)
		}
		assertValidationResult(t, got, ValidState, ValidationReasonValid, nil, nil)
	})

	t.Run("path build error is invalid", func(t *testing.T) {
		got, err := v.Validate(roles(&Route{
			PeerASN:   65020,
			PathError: commontypes.ErrASPathZeroASN,
		}))
		if !errors.Is(err, commontypes.ErrASPathZeroASN) {
			t.Fatalf("Validate() error=%v, want %v", err, commontypes.ErrASPathZeroASN)
		}
		if got.State != InvalidState || got.Reason != ValidationReasonInvalidASPath {
			t.Fatalf("Validate() = %s/%q, want invalid/%q", got.State, got.Reason, ValidationReasonInvalidASPath)
		}
	})

	t.Run("unresolved AS_TRANS is unknown", func(t *testing.T) {
		got, err := v.Validate(roles(&Route{
			PeerASN:   65020,
			ASPath:    seqPath(65020, commontypes.ASTrans, 65000),
			PathFlags: commontypes.PathUnresolvedASTrans,
		}))
		if err != nil {
			t.Fatalf("Validate() error=%v", err)
		}
		if got.State != UnknownState || got.Reason != ValidationReasonUnresolvedASTrans {
			t.Fatalf("Validate() = %s/%q, want unknown/%q", got.State, got.Reason, ValidationReasonUnresolvedASTrans)
		}
	})
}
