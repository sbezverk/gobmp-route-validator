package unicastip

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"time"

	"github.com/golang/glog"
	afisafi_processor "github.com/sbezverk/gobmp-route-validator/pkg/afisafi_processor"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	gobmpmessage "github.com/sbezverk/gobmp/pkg/message"
)

var _ afisafi_processor.AfiSafiProcessor = &UnicastIPProcessor{}

type UnicastIPProcessor struct{}

func (u *UnicastIPProcessor) GetRouteToInspect(msg []byte) (*commontypes.RouteToInspect, error) {
	m := &gobmpmessage.UnicastPrefix{}
	if err := json.Unmarshal(msg, m); err != nil {
		glog.Errorf("failed to unmarshal message: %v", err)
		return nil, fmt.Errorf("failed to unmarshal message: %v", err)
	}
	if m.Prefix == "" {
		return nil, commontypes.ErrMessagePrefixEmpty
	}
	if m.Action != "add" {
		return nil, nil
	}
	if m.BaseAttributes == nil {
		return nil, commontypes.ErrMessageBaseAttrsEmpty
	}
	if m.AFI != 1 && m.AFI != 2 {
		return nil, nil
	}
	if m.SAFI != 1 {
		return nil, nil
	}
	if m.IsAdjRIBOut || m.IsAdjRIBOutPost || m.IsLocRIB || m.IsLocRIBFiltered {
		return nil, nil
	}
	route := &commontypes.RouteToInspect{
		Action:         m.Action,
		AFI:            m.AFI,
		SAFI:           m.SAFI,
		Prefix:         m.Prefix,
		PrefixLen:      int(m.PrefixLen),
		IsIPv4:         m.IsIPv4,
		OriginAS:       m.OriginAS,
		ASPath:         m.BaseAttributes.ASPath,
		ASPathSegments: m.BaseAttributes.ASPathSegments,
		AS4Path:        m.BaseAttributes.AS4Path,
		PeerASN:        m.PeerASN,
		LocalASN:       m.LocalASN,
		PeerType:       m.PeerType,
		PathID:         m.PathID,
		LocalRouteRole: m.LocalRouteRole,
		PeerRouteRole:  m.PeerRouteRole,
		Timestamp: func(str string) time.Time {
			t, err := time.Parse(time.RFC3339, str)
			if err != nil {
				glog.Warningf("failed to parse timestamp %q: %v", str, err)
				return time.Now().UTC()
			}
			return t
		}(m.Timestamp),
	}
	var err error
	route.PeerIP, err = netip.ParseAddr(m.PeerIP)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", commontypes.ErrMessageInvalidPeerIP, err)
	}
	route.BMPSourceIP, err = netip.ParseAddr(m.RouterIP)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", commontypes.ErrMessageInvalidBMPSourceIP, err)
	}

	route.RouterIP, err = netip.ParseAddr(m.RouterIP)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", commontypes.ErrMessageInvalidRouterIP, err)
	}

	return route, nil
}
