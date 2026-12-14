package validator

import (
	"testing"

	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp-route-validator/pkg/rpki"
	"github.com/sbezverk/gobmp/pkg/bgp"
)

func TestEffectiveOriginAS(t *testing.T) {
	tests := []struct {
		name      string
		route     *commontypes.RouteToInspect
		wantASN   uint32
		wantState rpki.OriginASState
	}{
		{
			name: "final sequence ASN",
			route: &commontypes.RouteToInspect{
				ASPath: []uint32{64500, 64501},
				ASPathSegments: []bgp.ASPathSegment{
					{Type: uint8(ASSequence), ASNs: []uint32{64500, 64501}},
				},
			},
			wantASN: 64501, wantState: rpki.OriginASValid,
		},
		{
			name: "final set has no single origin",
			route: &commontypes.RouteToInspect{
				ASPath: []uint32{64500, 64501},
				ASPathSegments: []bgp.ASPathSegment{
					{Type: uint8(ASSet), ASNs: []uint32{64500, 64501}},
				},
			},
			wantASN: 0, wantState: rpki.OriginASNone,
		},
		{
			name: "trailing confederation sequence is unknown",
			route: &commontypes.RouteToInspect{
				ASPath: []uint32{64500, 64501},
				ASPathSegments: []bgp.ASPathSegment{
					{Type: uint8(ASSequence), ASNs: []uint32{64500}},
					{Type: uint8(ASConfedSequence), ASNs: []uint32{64501}},
				},
			},
			wantASN: 0, wantState: rpki.OriginASUnknown,
		},
		{
			name: "trailing confederation set is unknown",
			route: &commontypes.RouteToInspect{
				ASPath: []uint32{64500, 64501},
				ASPathSegments: []bgp.ASPathSegment{
					{Type: uint8(ASSequence), ASNs: []uint32{64500}},
					{Type: uint8(ASConfedSet), ASNs: []uint32{64501}},
				},
			},
			wantASN: 0, wantState: rpki.OriginASUnknown,
		},
		{
			name: "shorter flattened path takes precedence",
			route: &commontypes.RouteToInspect{
				ASPath: []uint32{64502},
				ASPathSegments: []bgp.ASPathSegment{
					{Type: uint8(ASSequence), ASNs: []uint32{64500}},
					{Type: uint8(ASConfedSequence), ASNs: []uint32{64501}},
				},
			},
			wantASN: 64502, wantState: rpki.OriginASValid,
		},
		{
			name: "flattened path without segments is invalid state",
			route: &commontypes.RouteToInspect{
				ASPath:   []uint32{64500, 64501},
				OriginAS: 64501,
			},
			wantASN: 0, wantState: rpki.OriginASInvalid,
		},
		{
			name: "unknown segment type is invalid state",
			route: &commontypes.RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{
					{Type: 99, ASNs: []uint32{64501}},
				},
			},
			wantASN: 0, wantState: rpki.OriginASInvalid,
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
