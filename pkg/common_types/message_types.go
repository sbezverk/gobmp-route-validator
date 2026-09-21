package commontypes

import (
	"context"
	"net"
	"time"

	"github.com/sbezverk/gobmp/pkg/bgp"
	"github.com/sbezverk/tools/kafka_consumer"
)

type ProcessorFunc func(ctx context.Context, msgChan <-chan *kafka_consumer.ObservedKafkaMessage)

type TopicProcessor struct {
	TopicName   string                                    // Kafka topic name
	MsgChn      chan *kafka_consumer.ObservedKafkaMessage // Channel for incoming messages
	ProcessFunc ProcessorFunc                             // Function to process batches
}

type InspectionEnvelope struct {
	Topic     string
	Partition int32
	Offset    int64
	Raw       []byte
	Route     *RouteToInspect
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
	PeerIP         net.IP
	BMPSourceIP    net.IP
	PeerType       uint8
	PathID         int32
	Timestamp      time.Time
}

type ValidationReason string
