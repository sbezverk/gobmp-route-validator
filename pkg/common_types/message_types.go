package commontypes

import (
	"context"
	"encoding/json"
	"errors"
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

type RouteToInspect struct {
	Action         string
	AFI            uint16
	SAFI           uint8
	Prefix         string
	PrefixLen      int
	IsIPv4         bool
	OriginAS       uint32
	ASPath         []uint32
	ASPathSegments []bgp.ASPathSegment
	AS4Path        []uint32
	PeerASN        uint32
	RouterIP       netip.Addr
	PeerIP         netip.Addr
	BMPSourceIP    netip.Addr
	PeerType       uint8
	PathID         uint32
	LocalASN       uint32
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

// outcomeJSON is the wire form of ValidationOutcome. An error interface has no exported
// fields and would serialize as {}, so the error is carried as its message.
type outcomeJSON struct {
	Validator string
	State     string
	Reason    ValidationReason
	Error     *string
	Details   any
}

func (o ValidationOutcome) MarshalJSON() ([]byte, error) {
	w := outcomeJSON{Validator: o.Validator, State: o.State, Reason: o.Reason, Details: o.Details}
	if o.Error != nil {
		msg := o.Error.Error()
		w.Error = &msg
	}

	return json.Marshal(w)
}

func (o *ValidationOutcome) UnmarshalJSON(data []byte) error {
	var w outcomeJSON
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	*o = ValidationOutcome{Validator: w.Validator, State: w.State, Reason: w.Reason, Details: w.Details}
	if w.Error != nil {
		o.Error = errors.New(*w.Error)
	}

	return nil
}

type ValidationEvent struct {
	Route    *RouteToInspect
	Raw      json.RawMessage
	Outcome  []*ValidationOutcome
	Metadata map[string]any
}
