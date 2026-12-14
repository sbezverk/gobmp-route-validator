package commontypes

import (
	"context"
	"encoding/json"
	"net/netip"
	"time"

	"github.com/sbezverk/gobmp/pkg/bgp"
	"github.com/sbezverk/tools/kafka_consumer"
)

type ObservedDelivery struct {
	*kafka_consumer.ObservedKafkaMessage
	AckCh chan<- error
}

type ProcessorFunc func(ctx context.Context, msgChan <-chan *ObservedDelivery)

type TopicProcessor struct {
	TopicName   string                 // Kafka topic name
	MsgChn      chan *ObservedDelivery // Channel for incoming messages
	ProcessFunc ProcessorFunc          // Function to process batches
}

type InspectionEnvelope struct {
	Raw   []byte
	Route *RouteToInspect
}

type ASPath struct {
	OriginAS       uint32
	ASPath         []uint32
	ASPathSegments []bgp.ASPathSegment
	PeerASN        uint32
}

type RouteToInspect struct {
	Action         string
	Prefix         string
	PrefixLen      int
	IsIPv4         bool
	OriginAS       uint32
	ASPath         []uint32
	ASPathSegments []bgp.ASPathSegment
	PeerASN        uint32
	RouterIP       netip.Addr
	PeerIP         netip.Addr
	BMPSourceIP    netip.Addr
	PeerType       uint8
	PathID         uint32
	LocalRouteRole *bgp.BGPRole
	PeerRouteRole  *bgp.BGPRole
	Timestamp      time.Time
}

type ValidationReason string

type ValidationOutcome struct {
	Validator string
	State     string           // valid, invalid, not_found, unavailable, error
	Reason    ValidationReason // invalid_asn, invalid_length, aspa_provider_invalid, etc.
	Error     error
	Details   any // optional typed/detail payload
}

type ValidationEvent struct {
	Route    *RouteToInspect
	Raw      json.RawMessage
	Outcome  []*ValidationOutcome
	Metadata map[string]any
}
