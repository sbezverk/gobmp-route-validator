package commontypes

import (
	"errors"
	"reflect"
	"testing"

	"github.com/sbezverk/gobmp/pkg/bgp"
)

func seg(t SegmentType, asns ...uint32) bgp.ASPathSegment {
	return bgp.ASPathSegment{Type: uint8(t), ASNs: asns}
}

func TestBuildEffectivePath(t *testing.T) {
	tests := []struct {
		name      string
		route     *RouteToInspect
		want      ASPath
		wantFlags PathFlags
		wantErr   error
	}{
		{
			name:    "nil route",
			route:   nil,
			wantErr: ErrRouteNil,
		},
		{
			name:  "empty path",
			route: &RouteToInspect{},
			want:  ASPath{},
		},
		{
			name: "single sequence",
			route: &RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{seg(SegmentTypeSequence, 100, 200, 300)},
				OriginAS:       300,
				PeerASN:        100,
			},
			want: ASPath{{Type: SegmentTypeSequence, ASNs: []uint32{100, 200, 300}}},
		},
		{
			name: "segments win over the flat path",
			route: &RouteToInspect{
				ASPath:         []uint32{1, 2, 3},
				ASPathSegments: []bgp.ASPathSegment{seg(SegmentTypeSequence, 100, 200)},
			},
			want: ASPath{{Type: SegmentTypeSequence, ASNs: []uint32{100, 200}}},
		},
		{
			name:      "flat path fallback",
			route:     &RouteToInspect{ASPath: []uint32{100, 200}},
			want:      ASPath{{Type: SegmentTypeSequence, ASNs: []uint32{100, 200}}},
			wantFlags: PathFlatFallback,
		},
		{
			name: "split sequences are merged and prepends are kept",
			route: &RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{
					seg(SegmentTypeSequence, 100, 100),
					{Type: uint8(SegmentTypeSequence)},
					seg(SegmentTypeSequence, 100, 200),
				},
			},
			want: ASPath{{Type: SegmentTypeSequence, ASNs: []uint32{100, 100, 100, 200}}},
		},
		{
			name: "trailing set is flagged and has no origin",
			route: &RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{seg(SegmentTypeSequence, 100), seg(SegmentTypeSet, 200, 300)},
				OriginAS:       300,
			},
			want: ASPath{
				{Type: SegmentTypeSequence, ASNs: []uint32{100}},
				{Type: SegmentTypeSet, ASNs: []uint32{200, 300}},
			},
			wantFlags: PathHasSet,
		},
		{
			name: "leading confederation segments",
			route: &RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{seg(SegmentTypeConfedSequence, 65001), seg(SegmentTypeSequence, 100, 200)},
				PeerASN:        100,
			},
			want: ASPath{
				{Type: SegmentTypeConfedSequence, ASNs: []uint32{65001}},
				{Type: SegmentTypeSequence, ASNs: []uint32{100, 200}},
			},
			wantFlags: PathHasConfed,
		},
		{
			name: "confederation only",
			route: &RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{seg(SegmentTypeConfedSequence, 65001)},
			},
			want:      ASPath{{Type: SegmentTypeConfedSequence, ASNs: []uint32{65001}}},
			wantFlags: PathHasConfed | PathNoExternalAS,
		},
		{
			name: "interleaved confederation segment is retained for validator-specific handling",
			route: &RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{
					seg(SegmentTypeSequence, 100),
					seg(SegmentTypeConfedSequence, 65001),
					seg(SegmentTypeSequence, 200),
				},
			},
			want: ASPath{
				{Type: SegmentTypeSequence, ASNs: []uint32{100}},
				{Type: SegmentTypeConfedSequence, ASNs: []uint32{65001}},
				{Type: SegmentTypeSequence, ASNs: []uint32{200}},
			},
			wantFlags: PathHasConfed,
		},
		{
			name:    "unknown segment type",
			route:   &RouteToInspect{ASPathSegments: []bgp.ASPathSegment{{Type: 9, ASNs: []uint32{100}}}},
			wantErr: ErrASPathInvalidSegmentType,
		},
		{
			name:    "ASN zero in segments",
			route:   &RouteToInspect{ASPathSegments: []bgp.ASPathSegment{seg(SegmentTypeSequence, 100, 0)}},
			wantErr: ErrASPathZeroASN,
		},
		{
			name:    "ASN zero in flat path",
			route:   &RouteToInspect{ASPath: []uint32{0}},
			wantErr: ErrASPathZeroASN,
		},
		{
			name: "AS_TRANS is replaced from AS4_PATH",
			route: &RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{seg(SegmentTypeSequence, 100, ASTrans, 301)},
				AS4Path:        []uint32{4200000000, 300},
			},
			want:      ASPath{{Type: SegmentTypeSequence, ASNs: []uint32{100, 4200000000, 300}}},
			wantFlags: PathAS4Merged,
		},
		{
			name: "AS_TRANS without AS4_PATH is unresolved",
			route: &RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{seg(SegmentTypeSequence, 100, ASTrans)},
			},
			want:      ASPath{{Type: SegmentTypeSequence, ASNs: []uint32{100, ASTrans}}},
			wantFlags: PathUnresolvedASTrans,
		},
		{
			name: "AS4_PATH longer than AS_PATH is ignored",
			route: &RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{seg(SegmentTypeSequence, ASTrans)},
				AS4Path:        []uint32{4200000000, 300},
			},
			want:      ASPath{{Type: SegmentTypeSequence, ASNs: []uint32{ASTrans}}},
			wantFlags: PathUnresolvedASTrans,
		},
		{
			name: "AS4_PATH is ignored when AS_PATH has no AS_TRANS",
			route: &RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{seg(SegmentTypeSequence, 100, 200)},
				AS4Path:        []uint32{300, 400},
			},
			want: ASPath{{Type: SegmentTypeSequence, ASNs: []uint32{100, 200}}},
		},
		{
			name: "AS4_PATH is not aligned across a set",
			route: &RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{seg(SegmentTypeSequence, ASTrans), seg(SegmentTypeSet, 200, 300)},
				AS4Path:        []uint32{4200000000, 200},
			},
			want: ASPath{
				{Type: SegmentTypeSequence, ASNs: []uint32{ASTrans}},
				{Type: SegmentTypeSet, ASNs: []uint32{200, 300}},
			},
			wantFlags: PathHasSet | PathUnresolvedASTrans,
		},
		{
			name: "origin and peer mismatches are flagged",
			route: &RouteToInspect{
				ASPathSegments: []bgp.ASPathSegment{seg(SegmentTypeSequence, 100, 200)},
				OriginAS:       999,
				PeerASN:        888,
			},
			want:      ASPath{{Type: SegmentTypeSequence, ASNs: []uint32{100, 200}}},
			wantFlags: PathOriginMismatch | PathPeerMismatch,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, flags, err := BuildEffectivePath(tt.route)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("path = %+v, want %+v", got, tt.want)
			}
			if flags != tt.wantFlags {
				t.Fatalf("flags = %b, want %b", flags, tt.wantFlags)
			}
		})
	}
}

func TestBuildEffectivePathDoesNotAliasRoute(t *testing.T) {
	route := &RouteToInspect{
		ASPathSegments: []bgp.ASPathSegment{seg(SegmentTypeSequence, 100, ASTrans)},
		AS4Path:        []uint32{4200000000},
	}
	path, _, err := BuildEffectivePath(route)
	if err != nil {
		t.Fatalf("BuildEffectivePath returned error: %v", err)
	}
	if path[0].ASNs[1] != 4200000000 {
		t.Fatalf("AS_TRANS was not replaced: %v", path[0].ASNs)
	}
	if route.ASPathSegments[0].ASNs[1] != ASTrans {
		t.Fatalf("route segments were modified: %v", route.ASPathSegments[0].ASNs)
	}
}

func TestASPathOrigin(t *testing.T) {
	tests := []struct {
		name     string
		path     ASPath
		wantASN  uint32
		wantKind OriginKind
	}{
		{"empty", ASPath{}, 0, OriginUnknown},
		{"sequence", ASPath{{Type: SegmentTypeSequence, ASNs: []uint32{1, 2}}}, 2, OriginASN},
		{"trailing set", ASPath{{Type: SegmentTypeSequence, ASNs: []uint32{1}}, {Type: SegmentTypeSet, ASNs: []uint32{2, 3}}}, 0, OriginASSet},
		{"trailing confederation sequence", ASPath{{Type: SegmentTypeConfedSequence, ASNs: []uint32{65001}}}, 0, OriginASConfed},
		{"trailing confederation set", ASPath{{Type: SegmentTypeConfedSet, ASNs: []uint32{65001, 65002}}}, 0, OriginASConfed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			asn, kind := tt.path.Origin()
			if asn != tt.wantASN || kind != tt.wantKind {
				t.Fatalf("Origin() = %d, %d; want %d, %d", asn, kind, tt.wantASN, tt.wantKind)
			}
		})
	}
}

func TestASPathNeighbor(t *testing.T) {
	tests := []struct {
		name   string
		path   ASPath
		want   uint32
		wantOK bool
	}{
		{"empty", ASPath{}, 0, false},
		{"sequence", ASPath{{Type: SegmentTypeSequence, ASNs: []uint32{1, 2}}}, 1, true},
		{"skips confederation", ASPath{{Type: SegmentTypeConfedSequence, ASNs: []uint32{65001}}, {Type: SegmentTypeSequence, ASNs: []uint32{7}}}, 7, true},
		{"leading set", ASPath{{Type: SegmentTypeSet, ASNs: []uint32{1, 2}}}, 0, false},
		{"confederation only", ASPath{{Type: SegmentTypeConfedSequence, ASNs: []uint32{65001}}}, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := tt.path.Neighbor()
			if got != tt.want || ok != tt.wantOK {
				t.Fatalf("Neighbor() = %d, %t; want %d, %t", got, ok, tt.want, tt.wantOK)
			}
		})
	}
}

func TestASPathLengthAndStripConfederations(t *testing.T) {
	path := ASPath{
		{Type: SegmentTypeConfedSequence, ASNs: []uint32{65001, 65002}},
		{Type: SegmentTypeSequence, ASNs: []uint32{1, 2, 3}},
		{Type: SegmentTypeConfedSet, ASNs: []uint32{65003, 65004}},
		{Type: SegmentTypeSet, ASNs: []uint32{4, 5}},
	}
	if got := path.Length(); got != 4 {
		t.Fatalf("Length() = %d, want 4 (sequence ASNs plus one for the set, confederation ignored)", got)
	}
	stripped := path.StripConfederations()
	want := ASPath{
		{Type: SegmentTypeSequence, ASNs: []uint32{1, 2, 3}},
		{Type: SegmentTypeSet, ASNs: []uint32{4, 5}},
	}
	if !reflect.DeepEqual(stripped, want) {
		t.Fatalf("StripConfederations() = %+v, want %+v", stripped, want)
	}
}

func TestASPathCollapsed(t *testing.T) {
	got, err := ASPath{
		{Type: SegmentTypeSequence, ASNs: []uint32{100, 100, 200}},
		{Type: SegmentTypeSequence, ASNs: []uint32{200, 300, 300}},
	}.Collapsed()
	if err != nil {
		t.Fatalf("Collapsed() returned error: %v", err)
	}
	if want := []uint32{100, 200, 300}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Collapsed() = %v, want %v", got, want)
	}

	for _, typ := range []SegmentType{SegmentTypeSet, SegmentTypeConfedSequence, SegmentTypeConfedSet} {
		if _, err := (ASPath{{Type: typ, ASNs: []uint32{1}}}).Collapsed(); !errors.Is(err, ErrASPathNotSequence) {
			t.Fatalf("Collapsed() with segment type %d error = %v, want %v", typ, err, ErrASPathNotSequence)
		}
	}
}

func TestASPathString(t *testing.T) {
	path := ASPath{
		{Type: SegmentTypeSequence, ASNs: []uint32{50123, 65630}},
		{Type: SegmentTypeConfedSet, ASNs: []uint32{65720, 65710}},
		{Type: SegmentTypeSet, ASNs: []uint32{65500}},
		{Type: SegmentTypeConfedSequence, ASNs: []uint32{64512}},
		{Type: 9, ASNs: []uint32{1}},
	}
	want := "AS_SEQUENCE(50123, 65630) AS_CONFED_SET(65720, 65710) AS_SET(65500) AS_CONFED_SEQUENCE(64512) UNKNOWN_SEGMENT_TYPE_9(1)"
	if got := path.String(); got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
	if got := (ASPath{}).String(); got != "" {
		t.Fatalf("String() of an empty path = %q, want empty", got)
	}
}
