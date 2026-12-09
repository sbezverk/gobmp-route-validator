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
	}{
		{prefix: "192.0.2.0", length: 24, isIPv4: true},
		{prefix: "2001:db8::", length: 32},
	} {
		t.Run(tt.prefix, func(t *testing.T) {
			raw := fmt.Appendf(nil, `{
				"action":"add", "prefix":%q, "prefix_len":%d, "is_ipv4":%t,
				"peer_ip":"192.0.2.1", "router_ip":"192.0.2.2",
				"origin_as":64497, "base_attrs":{"as_path":[64496,64497]},
				"timestamp":"2026-12-08T13:00:00.123456789Z"
			}`, tt.prefix, tt.length, tt.isIPv4)
			route, err := processor.GetRouteToInspect(raw)
			if err != nil {
				t.Fatal(err)
			}
			if route.Prefix != tt.prefix || route.PrefixLen != tt.length || route.IsIPv4 != tt.isIPv4 ||
				route.Action != "add" || route.OriginAS != 64497 || !slices.Equal(route.ASPath, []uint32{64496, 64497}) ||
				route.PeerIP != netip.MustParseAddr("192.0.2.1") || route.BMPSourceIP != netip.MustParseAddr("192.0.2.2") ||
				!route.Timestamp.Equal(time.Date(2026, 12, 8, 13, 0, 0, 123456789, time.UTC)) {
				t.Errorf("unexpected decoded route %+v", route)
			}
		})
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
		{`{"action":"add","prefix":"192.0.2.0","base_attrs":{},"peer_ip":"bad","timestamp":"2026-12-08T13:00:00Z"}`, commontypes.ErrMessageInvalidPeerIP},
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
