package unicastip

import (
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"testing"
	"time"

	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
)

func TestGetRouteToInspect(t *testing.T) {
	processor := &UnicastIPProcessor{}
	for _, tt := range []struct {
		prefix string
		length int
		isIPv4 bool
		afi    int
	}{
		{prefix: "192.0.2.0", length: 24, isIPv4: true, afi: 1},
		{prefix: "2001:db8::", length: 32, afi: 2},
	} {
		t.Run(tt.prefix, func(t *testing.T) {
			raw := fmt.Appendf(nil, `{
				"action":"add", "prefix":%q, "prefix_len":%d, "is_ipv4":%t,
				"afi":%d, "safi":1,
				"peer_ip":"192.0.2.1", "router_ip":"192.0.2.2",
				"origin_as":64497, "local_asn":64500, "base_attrs":{"as_path":[64496,64497]},
				"timestamp":"2026-12-08T13:00:00.123456789Z"
			}`, tt.prefix, tt.length, tt.isIPv4, tt.afi)
			route, err := processor.GetRouteToInspect(raw)
			if err != nil {
				t.Fatal(err)
			}
			if route == nil || route.Prefix != tt.prefix || route.PrefixLen != tt.length || route.IsIPv4 != tt.isIPv4 || route.AFI != uint16(tt.afi) || route.SAFI != 1 ||
				route.Action != "add" || route.OriginAS != 64497 || route.LocalASN != 64500 || !slices.Equal(route.ASPath, []uint32{64496, 64497}) ||
				route.PeerIP != netip.MustParseAddr("192.0.2.1") || route.BMPSourceIP != netip.MustParseAddr("192.0.2.2") ||
				!route.Timestamp.Equal(time.Date(2026, 12, 8, 13, 0, 0, 123456789, time.UTC)) {
				t.Errorf("unexpected decoded route %+v", route)
			}
		})
	}
}

func TestGetRouteToInspectSkipsIneligibleRoutes(t *testing.T) {
	processor := &UnicastIPProcessor{}
	tests := []struct {
		name     string
		metadata string
	}{
		{name: "missing AFI", metadata: `"safi":1`},
		{name: "missing SAFI", metadata: `"afi":1`},
		{name: "unsupported AFI", metadata: `"afi":16388,"safi":1`},
		{name: "labeled unicast", metadata: `"afi":1,"safi":4`},
		{name: "adj-rib-out", metadata: `"afi":1,"safi":1,"is_adj_rib_out":true`},
		{name: "adj-rib-out post-policy", metadata: `"afi":1,"safi":1,"is_adj_rib_out_post_policy":true`},
		{name: "loc-rib", metadata: `"afi":1,"safi":1,"is_loc_rib":true`},
		{name: "filtered loc-rib", metadata: `"afi":1,"safi":1,"is_loc_rib_filtered":true`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw := fmt.Appendf(nil, `{
				"action":"add", "prefix":"198.51.100.0", "prefix_len":24,
				%s,
				"peer_ip":"192.0.2.1", "router_ip":"192.0.2.2",
				"base_attrs":{"as_path":[64496,64497]}
			}`, tt.metadata)
			route, err := processor.GetRouteToInspect(raw)
			if err != nil {
				t.Fatalf("GetRouteToInspect() error = %v", err)
			}
			if route != nil {
				t.Fatalf("GetRouteToInspect() = %+v, want route to be skipped", route)
			}
		})
	}
}

func TestGetRouteToInspectKeepsInboundPostPolicyRoute(t *testing.T) {
	processor := &UnicastIPProcessor{}
	raw := []byte(`{
		"action":"add", "prefix":"198.51.100.0", "prefix_len":24,
		"afi":1, "safi":1, "is_adj_rib_in_post_policy":true,
		"peer_ip":"192.0.2.1", "router_ip":"192.0.2.2",
		"base_attrs":{"as_path":[64496,64497]}
	}`)

	route, err := processor.GetRouteToInspect(raw)
	if err != nil {
		t.Fatalf("GetRouteToInspect() error = %v", err)
	}
	if route == nil {
		t.Fatal("GetRouteToInspect() returned nil for eligible inbound post-policy route")
	}
}

func TestGetRouteToInspectRejectsIncompleteMessages(t *testing.T) {
	processor := &UnicastIPProcessor{}
	for _, tt := range []struct {
		raw  string
		want error
	}{
		{`{}`, commontypes.ErrMessagePrefixEmpty},
		{`{"action":"add","prefix":"192.0.2.0"}`, commontypes.ErrMessageBaseAttrsEmpty},
		{`{"action":"add","prefix":"192.0.2.0","afi":1,"safi":1,"base_attrs":{},"peer_ip":"bad","timestamp":"2026-12-08T13:00:00Z"}`, commontypes.ErrMessageInvalidPeerIP},
	} {
		if _, err := processor.GetRouteToInspect([]byte(tt.raw)); !errors.Is(err, tt.want) {
			t.Errorf("GetRouteToInspect(%s) returned %v, want %v", tt.raw, err, tt.want)
		}
	}
}

func TestGetRouteToInspectSkipsWithdrawals(t *testing.T) {
	processor := &UnicastIPProcessor{}
	for _, raw := range []string{
		`{"action":"del","prefix":"192.0.2.0","prefix_len":24,"is_ipv4":true}`,
		`{"action":"del","prefix":"2001:db8::","prefix_len":32,"base_attrs":{"as_path":[64496]}}`,
	} {
		if route, err := processor.GetRouteToInspect([]byte(raw)); route != nil || err != nil {
			t.Errorf("GetRouteToInspect(%s) = %+v, %v, want an intentional skip", raw, route, err)
		}
	}
}
