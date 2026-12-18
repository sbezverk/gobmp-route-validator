package validator

import (
	"testing"

	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp-route-validator/pkg/rpki"
	"github.com/sbezverk/gobmp/pkg/bgp"
)

func TestEffectiveOriginAS(t *testing.T) {
	seq := uint8(commontypes.SegmentTypeSequence)
	set := uint8(commontypes.SegmentTypeSet)
	confedSeq := uint8(commontypes.SegmentTypeConfedSequence)
	confedSet := uint8(commontypes.SegmentTypeConfedSet)

	tests := []struct {
		name      string
		route     *commontypes.RouteToInspect
		wantASN   uint32
		wantState rpki.OriginASState
	}{
		{
			name: "final sequence ASN",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{{Type: seq, ASNs: []uint32{64500, 64501}}},
			},
			wantASN: 64501, wantState: rpki.OriginASValid,
		},
		{
			name: "prepended origin is the origin",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{{Type: seq, ASNs: []uint32{64500, 64501, 64501}}},
			},
			wantASN: 64501, wantState: rpki.OriginASValid,
		},
		{
			name: "final set has no single origin",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{{Type: set, ASNs: []uint32{64500, 64501}}},
			},
			wantASN: 0, wantState: rpki.OriginASNone,
		},
		{
			name: "final set after a sequence has no single origin and ignores OriginAS",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{
					{Type: seq, ASNs: []uint32{64500}},
					{Type: set, ASNs: []uint32{64501, 64502}},
				},
				OriginAS: 64502,
			},
			wantASN: 0, wantState: rpki.OriginASNone,
		},
		{
			name: "leading confederation sequence does not affect the origin",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{
					{Type: confedSeq, ASNs: []uint32{65001}},
					{Type: seq, ASNs: []uint32{64500, 64501}},
				},
			},
			wantASN: 64501, wantState: rpki.OriginASValid,
		},
		{
			name: "confederation only path uses local ASN",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{
					{Type: confedSeq, ASNs: []uint32{65001}},
					{Type: confedSet, ASNs: []uint32{65002}},
				},
				LocalASN: 65000,
			},
			wantASN: 65000, wantState: rpki.OriginASValid,
		},
		{
			name: "trailing confederation sequence uses local ASN",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{
					{Type: seq, ASNs: []uint32{64500}},
					{Type: confedSeq, ASNs: []uint32{64501}},
				},
				LocalASN: 65000,
			},
			wantASN: 65000, wantState: rpki.OriginASValid,
		},
		{
			name: "trailing confederation set uses local ASN",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{
					{Type: seq, ASNs: []uint32{64500}},
					{Type: confedSet, ASNs: []uint32{64501, 64502}},
				},
				LocalASN: 65000,
			},
			wantASN: 65000, wantState: rpki.OriginASValid,
		},
		{
			name: "trailing confederation segment without local ASN is unknown",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{
					{Type: seq, ASNs: []uint32{64500}},
					{Type: confedSet, ASNs: []uint32{64501, 64502}},
				},
			},
			wantASN: 0, wantState: rpki.OriginASUnknown,
		},
		{
			name: "trailing confederation sequence without local ASN is unknown",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{
					{Type: seq, ASNs: []uint32{64500}},
					{Type: confedSeq, ASNs: []uint32{64501}},
				},
			},
			wantASN: 0, wantState: rpki.OriginASUnknown,
		},
		{
			name: "confederation between sequences does not hide final sequence origin",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{
					{Type: seq, ASNs: []uint32{64500}},
					{Type: confedSeq, ASNs: []uint32{65001}},
					{Type: seq, ASNs: []uint32{64501}},
				},
			},
			wantASN: 64501, wantState: rpki.OriginASValid,
		},
		{
			name: "segments take precedence over the flat path",
			route: &commontypes.RouteToInspect{
				ASPath:         []uint32{64502},
				ASPathSegments: []bgp.ASPathSegment{{Type: seq, ASNs: []uint32{64500, 64501}}},
			},
			wantASN: 64501, wantState: rpki.OriginASValid,
		},
		{
			name: "flat path without segments is treated as a sequence",
			route: &commontypes.RouteToInspect{
				ASPath:   []uint32{64500, 64501},
				OriginAS: 64501,
			},
			wantASN: 64501, wantState: rpki.OriginASValid,
		},
		{
			name:      "empty path uses local ASN",
			route:     &commontypes.RouteToInspect{OriginAS: 64501, LocalASN: 65000},
			wantASN:   65000,
			wantState: rpki.OriginASValid,
		},
		{
			name:      "empty path without local ASN is unknown",
			route:     &commontypes.RouteToInspect{OriginAS: 64501},
			wantASN:   0,
			wantState: rpki.OriginASUnknown,
		},
		{
			name: "unknown segment type is invalid",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{{Type: 99, ASNs: []uint32{64501}}},
			},
			wantASN: 0, wantState: rpki.OriginASInvalid,
		},
		{
			name: "ASN zero is invalid",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{{Type: seq, ASNs: []uint32{64500, 0}}},
			},
			wantASN: 0, wantState: rpki.OriginASInvalid,
		},
		{
			name: "AS_TRANS origin is resolved from AS4_PATH",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{{Type: seq, ASNs: []uint32{64500, commontypes.ASTrans}}},
				AS4Path:        []uint32{4200000000},
			},
			wantASN: 4200000000, wantState: rpki.OriginASValid,
		},
		{
			name: "unresolved AS_TRANS origin is unknown",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{{Type: seq, ASNs: []uint32{64500, commontypes.ASTrans}}},
			},
			wantASN: 0, wantState: rpki.OriginASUnknown,
		},
		{
			name: "unresolved AS_TRANS before a known origin does not affect it",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{{Type: seq, ASNs: []uint32{commontypes.ASTrans, 64501}}},
			},
			wantASN: 64501, wantState: rpki.OriginASValid,
		},
	}

	validator := &RPKIRouteValidator{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotASN, gotState := validator.effectiveOriginAS(tt.route)
			if gotASN != tt.wantASN || gotState != tt.wantState {
				t.Fatalf("effectiveOriginAS()=(%d,%d), want (%d,%d)", gotASN, gotState, tt.wantASN, tt.wantState)
			}
		})
	}
}
