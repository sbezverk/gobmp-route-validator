package validator

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sbezverk/gobmp-route-validator/pkg/afisafi_processor/unicast_ip"
	"github.com/sbezverk/gobmp-route-validator/pkg/aspa"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp-route-validator/pkg/rpki"
	"github.com/sbezverk/gobmp-route-validator/pkg/snapshot"
	"github.com/sbezverk/gobmp/pkg/bgp"
	gobmpmessage "github.com/sbezverk/gobmp/pkg/message"
)

// TestAS4PathFlowsFromGoBMPMessageThroughBothValidators covers the decoded GoBMP
// message mapping and both validator adapters. The testbed's bgpinjector route API
// cannot currently construct a legacy AS_PATH + AS4_PATH update, so these cases
// start at the parsed GoBMP message boundary where both attributes are present.
func TestAS4PathFlowsFromGoBMPMessageThroughBothValidators(t *testing.T) {
	const as4ASN uint32 = 4200000000

	tests := []struct {
		name           string
		prefix         string
		asPath         []uint32
		segments       []bgp.ASPathSegment // overrides the single AS_SEQUENCE built from asPath
		as4Path        []uint32
		originAS       uint32
		localASN       uint32
		roaASN         uint32
		aspas          []aspa.ASPA
		wantRPKIState  string
		wantRPKIReason commontypes.ValidationReason
		wantASPAState  string
		wantASPAReason commontypes.ValidationReason
	}{
		{
			name:     "AS4_PATH reconstructs the origin",
			prefix:   "198.51.100.0",
			asPath:   []uint32{65020, commontypes.ASTrans},
			as4Path:  []uint32{as4ASN},
			originAS: commontypes.ASTrans,
			roaASN:   as4ASN,
			aspas: []aspa.ASPA{
				{Customer: fmt.Sprintf("AS%d", as4ASN), Providers: []string{"AS65020"}, TA: "test"},
			},
			wantRPKIState:  rpki.ValidState.String(),
			wantRPKIReason: rpki.ValidationReasonMatchingROA,
			wantASPAState:  aspa.ValidState.String(),
			wantASPAReason: aspa.ValidationReasonValid,
		},
		{
			name:     "AS4_PATH reconstructs an intermediate hop",
			prefix:   "198.51.101.0",
			asPath:   []uint32{65020, commontypes.ASTrans, 65005},
			as4Path:  []uint32{as4ASN, 65005},
			originAS: 65005,
			roaASN:   65005,
			aspas: []aspa.ASPA{
				{Customer: "AS65005", Providers: []string{fmt.Sprintf("AS%d", as4ASN)}, TA: "test"},
				{Customer: fmt.Sprintf("AS%d", as4ASN), Providers: []string{"AS65020"}, TA: "test"},
			},
			wantRPKIState:  rpki.ValidState.String(),
			wantRPKIReason: rpki.ValidationReasonMatchingROA,
			wantASPAState:  aspa.ValidState.String(),
			wantASPAReason: aspa.ValidationReasonValid,
		},
		{
			name:     "unresolved origin AS_TRANS is unchecked",
			prefix:   "198.51.102.0",
			asPath:   []uint32{65020, commontypes.ASTrans},
			originAS: commontypes.ASTrans,
			roaASN:   as4ASN,
			aspas: []aspa.ASPA{
				{Customer: fmt.Sprintf("AS%d", as4ASN), Providers: []string{"AS65020"}, TA: "test"},
			},
			wantRPKIState:  rpki.UnknownState.String(),
			wantRPKIReason: rpki.ValidationReasonOriginASUnknown,
			wantASPAState:  aspa.UnknownState.String(),
			wantASPAReason: aspa.ValidationReasonUnresolvedASTrans,
		},
		{
			name:     "AS4_PATH longer than AS_PATH is ignored",
			prefix:   "198.51.104.0",
			asPath:   []uint32{65020, commontypes.ASTrans},
			as4Path:  []uint32{as4ASN, 65005, 65006},
			originAS: commontypes.ASTrans,
			roaASN:   as4ASN,
			aspas: []aspa.ASPA{
				{Customer: fmt.Sprintf("AS%d", as4ASN), Providers: []string{"AS65020"}, TA: "test"},
			},
			wantRPKIState:  rpki.UnknownState.String(),
			wantRPKIReason: rpki.ValidationReasonOriginASUnknown,
			wantASPAState:  aspa.UnknownState.String(),
			wantASPAReason: aspa.ValidationReasonUnresolvedASTrans,
		},
		{
			name:     "native four-octet path is preserved",
			prefix:   "198.51.103.0",
			asPath:   []uint32{65020, as4ASN},
			originAS: as4ASN,
			roaASN:   as4ASN,
			aspas: []aspa.ASPA{
				{Customer: fmt.Sprintf("AS%d", as4ASN), Providers: []string{"AS65020"}, TA: "test"},
			},
			wantRPKIState:  rpki.ValidState.String(),
			wantRPKIReason: rpki.ValidationReasonMatchingROA,
			wantASPAState:  aspa.ValidState.String(),
			wantASPAReason: aspa.ValidationReasonValid,
		},
		{
			name:   "leading confederation segment is ignored by ROV and rejected by ASPA",
			prefix: "198.51.105.0",
			segments: []bgp.ASPathSegment{
				{Type: uint8(commontypes.SegmentTypeConfedSequence), ASNs: []uint32{64512}},
				{Type: uint8(commontypes.SegmentTypeSequence), ASNs: []uint32{65020, 65005}},
			},
			originAS: 65005,
			roaASN:   65005,
			aspas: []aspa.ASPA{
				{Customer: "AS65005", Providers: []string{"AS65020"}, TA: "test"},
			},
			wantRPKIState:  rpki.ValidState.String(),
			wantRPKIReason: rpki.ValidationReasonMatchingROA,
			wantASPAState:  aspa.InvalidState.String(),
			wantASPAReason: aspa.ValidationReasonUnsupportedASPathSegment,
		},
		{
			name:   "trailing confederation sequence uses local ASN for ROV",
			prefix: "198.51.106.0",
			segments: []bgp.ASPathSegment{
				{Type: uint8(commontypes.SegmentTypeSequence), ASNs: []uint32{65020, 65005}},
				{Type: uint8(commontypes.SegmentTypeConfedSequence), ASNs: []uint32{64512}},
			},
			originAS: 64512,
			localASN: 65005,
			roaASN:   65005,
			aspas: []aspa.ASPA{
				{Customer: "AS65005", Providers: []string{"AS65020"}, TA: "test"},
			},
			wantRPKIState:  rpki.ValidState.String(),
			wantRPKIReason: rpki.ValidationReasonMatchingROA,
			wantASPAState:  aspa.InvalidState.String(),
			wantASPAReason: aspa.ValidationReasonUnsupportedASPathSegment,
		},
		{
			name:   "trailing confederation set uses local ASN for ROV",
			prefix: "198.51.107.0",
			segments: []bgp.ASPathSegment{
				{Type: uint8(commontypes.SegmentTypeSequence), ASNs: []uint32{65020, 65005}},
				{Type: uint8(commontypes.SegmentTypeConfedSet), ASNs: []uint32{64512, 64513}},
			},
			originAS: 64512,
			localASN: 65005,
			roaASN:   65005,
			aspas: []aspa.ASPA{
				{Customer: "AS65005", Providers: []string{"AS65020"}, TA: "test"},
			},
			wantRPKIState:  rpki.ValidState.String(),
			wantRPKIReason: rpki.ValidationReasonMatchingROA,
			wantASPAState:  aspa.InvalidState.String(),
			wantASPAReason: aspa.ValidationReasonUnsupportedASPathSegment,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)

			rpkiValidator := newAS4RPKIValidator(t, ctx, tt.prefix, tt.roaASN)
			aspaValidator := newAS4ASPAValidator(t, ctx, tt.aspas)

			localRole := bgp.BGPRoleProvider
			peerRole := bgp.BGPRoleCustomer
			segments := tt.segments
			asPath := tt.asPath
			if segments == nil {
				segments = []bgp.ASPathSegment{{Type: uint8(commontypes.SegmentTypeSequence), ASNs: tt.asPath}}
			} else {
				asPath = nil
				for _, seg := range segments {
					asPath = append(asPath, seg.ASNs...)
				}
			}
			message := gobmpmessage.UnicastPrefix{
				Action:         "add",
				RouterIP:       "192.0.2.1",
				PeerIP:         "192.0.2.2",
				PeerASN:        65020,
				LocalASN:       tt.localASN,
				Prefix:         tt.prefix,
				PrefixLen:      24,
				AFI:            1,
				SAFI:           1,
				IsIPv4:         true,
				OriginAS:       tt.originAS,
				Timestamp:      time.Now().UTC().Format(time.RFC3339),
				LocalRouteRole: &localRole,
				PeerRouteRole:  &peerRole,
				BaseAttributes: &bgp.BaseAttributes{
					ASPath:         asPath,
					ASPathSegments: segments,
					AS4Path:        tt.as4Path,
				},
			}
			payload, err := json.Marshal(message)
			if err != nil {
				t.Fatalf("marshal GoBMP message: %v", err)
			}
			route, err := (&unicastip.UnicastIPProcessor{}).GetRouteToInspect(payload)
			if err != nil {
				t.Fatalf("GetRouteToInspect() error: %v", err)
			}

			rpkiOutcome := (&RPKIRouteValidator{Validator: rpkiValidator}).Validate(ctx, route)
			aspaOutcome := (&ASPARouteValidator{Validator: aspaValidator}).Validate(ctx, route)
			if rpkiOutcome.Reason == rpki.ValidationReasonSnapshotUnavailable ||
				(aspaOutcome.State == aspa.UnknownState.String() && aspaOutcome.Reason == aspa.ValidationReasonSnapshotUnavailable) {
				waitForAS4SnapshotReady(t, ctx, rpkiValidator, aspaValidator, route)
				rpkiOutcome = (&RPKIRouteValidator{Validator: rpkiValidator}).Validate(ctx, route)
				aspaOutcome = (&ASPARouteValidator{Validator: aspaValidator}).Validate(ctx, route)
			}

			if rpkiOutcome.State != tt.wantRPKIState || rpkiOutcome.Reason != tt.wantRPKIReason {
				t.Errorf("RPKI outcome=(%s, %s), want (%s, %s)", rpkiOutcome.State, rpkiOutcome.Reason, tt.wantRPKIState, tt.wantRPKIReason)
			}
			if aspaOutcome.State != tt.wantASPAState || aspaOutcome.Reason != tt.wantASPAReason {
				t.Errorf("ASPA outcome=(%s, %s), want (%s, %s)", aspaOutcome.State, aspaOutcome.Reason, tt.wantASPAState, tt.wantASPAReason)
			}
		})
	}
}

func newAS4RPKIValidator(t *testing.T, ctx context.Context, prefix string, asn uint32) *rpki.Validator {
	t.Helper()
	now := time.Now().UTC()
	payload, err := json.Marshal(rpki.VRPTable{
		Metadata: rpki.Metadata{Generated: now.Unix(), GeneratedTime: now.Format(time.RFC3339)},
		ROAs:     []rpki.ROA{{ASN: fmt.Sprintf("AS%d", asn), Prefix: prefix + "/24", MaxLength: 24, TA: "test"}},
	})
	if err != nil {
		t.Fatalf("marshal VRP fixture: %v", err)
	}
	path := writeAS4Fixture(t, "vrps.json", payload)
	validator, err := rpki.NewValidator(ctx, &rpki.ValidatorConfig{SnapshotConfig: as4SnapshotConfig("as4-rpki", path)}, nil)
	if err != nil {
		t.Fatalf("create RPKI validator: %v", err)
	}
	return validator
}

func newAS4ASPAValidator(t *testing.T, ctx context.Context, records []aspa.ASPA) *aspa.Validator {
	t.Helper()
	now := time.Now().UTC()
	payload, err := json.Marshal(aspa.ASPATable{
		Metadata: aspa.Metadata{Generated: now.Unix(), GeneratedTime: now.Format(time.RFC3339)},
		ASPAs:    records,
	})
	if err != nil {
		t.Fatalf("marshal ASPA fixture: %v", err)
	}
	path := writeAS4Fixture(t, "aspas.json", payload)
	validator, err := aspa.NewValidator(ctx, &aspa.ValidatorConfig{
		SnapshotConfig: as4SnapshotConfig("as4-aspa", path),
	}, nil)
	if err != nil {
		t.Fatalf("create ASPA validator: %v", err)
	}
	return validator
}

func as4SnapshotConfig(name, file string) snapshot.SourceConfig {
	return snapshot.SourceConfig{
		Name:              name,
		SourceType:        "file",
		SourceFormat:      "json",
		SourceFile:        file,
		LoadRetryInterval: 5 * time.Millisecond,
		RefreshInterval:   time.Hour,
		StaleAfter:        time.Hour,
		ExpireAfter:       24 * time.Hour,
		RequireInitial:    true,
	}
}

func writeAS4Fixture(t *testing.T, name string, payload []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, payload, 0o600); err != nil {
		t.Fatalf("write fixture %s: %v", name, err)
	}
	return path
}

func waitForAS4SnapshotReady(t *testing.T, ctx context.Context, rpkiValidator *rpki.Validator, aspaValidator *aspa.Validator, route *commontypes.RouteToInspect) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		rpkiOutcome := (&RPKIRouteValidator{Validator: rpkiValidator}).Validate(ctx, route)
		aspaOutcome := (&ASPARouteValidator{Validator: aspaValidator}).Validate(ctx, route)
		rpkiReady := rpkiOutcome.Reason != rpki.ValidationReasonSnapshotUnavailable
		aspaReady := aspaOutcome.Reason != aspa.ValidationReasonSnapshotUnavailable
		if rpkiReady && aspaReady {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context cancelled while waiting for validation snapshots: %v", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Fatal("validation snapshots did not become ready")
}
