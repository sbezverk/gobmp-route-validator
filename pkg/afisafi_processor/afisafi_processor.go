package afisafiprocessor

import (
	"time"

	"github.com/golang/glog"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
)

type AfiSafiProcessor interface {
	GetRouteToInspect(msg []byte) (*commontypes.RouteToInspect, error)
}

type AfiSafiProcessorRegistryType map[string]AfiSafiProcessor

func RouteTimestamp(raw string, fallback time.Time) time.Time {
	if raw == "" {
		return fallback
	}
	ts, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		glog.Warningf("failed to parse route timestamp %q: %v", raw, err)
		return fallback
	}

	return ts.UTC()
}
