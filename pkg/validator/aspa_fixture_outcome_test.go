package validator

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/sbezverk/gobmp-route-validator/pkg/aspa"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp/pkg/bgp"
)

const aspaUpstreamTestcaseDir = "../../testdata/testcases/aspa/upstream"

// TestUnsupportedSegmentFixturesMatchValidatorOutcome keeps the validator v2 selectors of the
// unsupported-segment testbed cases in step with what the validators actually publish. The
// testbed router prepends its own AS (50123) as a leading AS_SEQUENCE.
func TestUnsupportedSegmentFixturesMatchValidatorOutcome(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(aspaUpstreamTestcaseDir, "as_*_invalid.json"))
	if err != nil {
		t.Fatalf("glob testcases: %v", err)
	}
	if len(files) == 0 {
		t.Skipf("testcases not found under %s", aspaUpstreamTestcaseDir)
	}
	segmentTypes := map[string]commontypes.SegmentType{
		"as_set":             commontypes.SegmentTypeSet,
		"as_sequence":        commontypes.SegmentTypeSequence,
		"as_confed_sequence": commontypes.SegmentTypeConfedSequence,
		"as_confed_set":      commontypes.SegmentTypeConfedSet,
	}
	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			raw, err := os.ReadFile(file)
			if err != nil {
				t.Fatalf("read testcase: %v", err)
			}
			var tc struct {
				Inject struct {
					Body struct {
						NLRI struct {
							Prefix string `json:"prefix"`
						} `json:"nlri"`
						Segments []struct {
							Type string   `json:"type"`
							ASNs []uint32 `json:"asns"`
						} `json:"as_path_segments"`
					} `json:"body"`
				} `json:"inject"`
				Observe struct {
					Match struct {
						Outcome []any `json:"Outcome"`
					} `json:"match"`
				} `json:"observe"`
			}
			if err := json.Unmarshal(raw, &tc); err != nil {
				t.Fatalf("parse testcase: %v", err)
			}

			segments := []bgp.ASPathSegment{{Type: uint8(commontypes.SegmentTypeSequence), ASNs: []uint32{50123}}}
			for _, s := range tc.Inject.Body.Segments {
				typ, ok := segmentTypes[s.Type]
				if !ok {
					t.Fatalf("unknown segment type %q", s.Type)
				}
				segments = append(segments, bgp.ASPathSegment{Type: uint8(typ), ASNs: s.ASNs})
			}
			localRole, peerRole := bgp.BGPRoleProvider, bgp.BGPRoleCustomer
			prefix := tc.Inject.Body.NLRI.Prefix[:len(tc.Inject.Body.NLRI.Prefix)-len("/24")]
			route := &commontypes.RouteToInspect{
				Action:         "add",
				Prefix:         prefix,
				PrefixLen:      24,
				IsIPv4:         true,
				PeerASN:        50123,
				ASPathSegments: segments,
				LocalRouteRole: &localRole,
				PeerRouteRole:  &peerRole,
			}

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			rpkiValidator := newAS4RPKIValidator(t, ctx, "203.0.113.0", 65000)
			aspaValidator := newAS4ASPAValidator(t, ctx, []aspa.ASPA{{Customer: "AS65000", Providers: []string{"AS65010"}, TA: "test"}})
			waitForAS4SnapshotReady(t, ctx, rpkiValidator, aspaValidator, route)

			outcomes := []commontypes.ValidationOutcome{
				(&RPKIRouteValidator{Validator: rpkiValidator}).Validate(ctx, route),
				(&ASPARouteValidator{Validator: aspaValidator}).Validate(ctx, route),
			}
			published, err := json.Marshal(outcomes)
			if err != nil {
				t.Fatalf("marshal outcomes: %v", err)
			}
			var got []any
			if err := json.Unmarshal(published, &got); err != nil {
				t.Fatalf("unmarshal outcomes: %v", err)
			}
			if !reflect.DeepEqual(got, tc.Observe.Match.Outcome) {
				t.Fatalf("published outcome differs from the testcase selector\n got: %s\nwant: %s", published, mustMarshal(t, tc.Observe.Match.Outcome))
			}
		})
	}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	return b
}
