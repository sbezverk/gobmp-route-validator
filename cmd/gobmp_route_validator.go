package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/golang/glog"
	"github.com/sbezverk/tools"

	gobmptopics "github.com/sbezverk/gobmp/pkg/kafka"
	gobmpmessage "github.com/sbezverk/gobmp/pkg/message"
	"github.com/sbezverk/tools/kafka_consumer"
)

var (
	kafkaAddr string
)

func init() {
	flag.StringVar(&kafkaAddr, "kafka", "127.0.0.1:9092", "Kafka server address (default: 127.0.0.1:9092)")
}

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
	Action      string
	Prefix      string
	PrefixLen   int
	IsIPv4      bool
	OriginAS    uint32
	ASPath      []uint32
	PeerASN     uint32
	PeerIP      net.IP
	BMPSourceIP net.IP
	PeerType    uint8
	PathID      int32
	Timestamp   time.Time
}

func tempProcFunc(ctx context.Context, msgChan <-chan *kafka_consumer.ObservedKafkaMessage) {
	for {
		select {
		case <-ctx.Done():
			glog.Info("shutdown signal received")
			return
		case msg, ok := <-msgChan:
			if !ok {
				glog.Info("message channel closed")
				return
			}
			m := &gobmpmessage.UnicastPrefix{}
			if err := json.Unmarshal(msg.Raw, m); err != nil {
				glog.Errorf("failed to unmarshal message from topic %s: %v", msg.Topic, err)
				continue
			}
			if m.Action == "add" {
				if m.BaseAttributes == nil {
					glog.Errorf("missing base attributes in message from topic %s", msg.Topic)
					continue
				}
				route := &RouteToInspect{
					Action:      m.Action,
					Prefix:      m.Prefix,
					PrefixLen:   int(m.PrefixLen),
					IsIPv4:      m.IsIPv4,
					OriginAS:    m.OriginAS,
					ASPath:      m.BaseAttributes.ASPath,
					PeerASN:     m.PeerASN,
					PeerIP:      net.ParseIP(m.PeerIP),
					PeerType:    m.PeerType,
					BMPSourceIP: net.ParseIP(m.RouterIP),
					PathID:      m.PathID,
					Timestamp:   routeTimestamp(m.Timestamp, msg.Timestamp),
				}
				env := &InspectionEnvelope{
					Topic:     msg.Topic,
					Partition: msg.Partition,
					Offset:    msg.Offset,
					Raw:       msg.Raw,
					Route:     route,
				}
				// Processing delete message is probably not needed.
				glog.Infof("Received message from topic %s: %+v", msg.Topic, env)
			}
		}
	}
}

func main() {
	logo := `
	+-----------------------------------------------+
	| gobmp-route-validator                  v0.1.0 |
	| Developed and maintained by Serguei Bezverkhi |
	| sbezverk@cisco.com                            |
	+-----------------------------------------------+
	`

	flag.Parse()
	_ = flag.Set("logtostderr", "true")

	glog.Info(logo)

	var err error

	topicProcessors := []TopicProcessor{
		{
			TopicName:   gobmptopics.UnicastMessageV4Topic,
			MsgChn:      make(chan *kafka_consumer.ObservedKafkaMessage, 1000),
			ProcessFunc: tempProcFunc,
		},
		{
			TopicName:   gobmptopics.UnicastMessageV6Topic,
			MsgChn:      make(chan *kafka_consumer.ObservedKafkaMessage, 1000),
			ProcessFunc: tempProcFunc,
		},
	}
	// Root context: cancelled when a shutdown signal (SIGINT/SIGTERM) is received.
	// This allows retry loops in the Kafka consumer constructor to be interrupted
	// cleanly if the operator wants to stop the application before it connects.
	ctx, cancelCtx := context.WithCancel(context.Background())
	defer cancelCtx()
	stop := tools.SetupSignalHandler()
	go func() {
		<-stop
		cancelCtx()
	}()

	brokers := strings.Split(kafkaAddr, ",")
	for _, broker := range brokers {
		_, kPort, err := net.SplitHostPort(broker)
		if err != nil {
			glog.Errorf("Invalid Kafka broker address %q (expected host:port): %v", broker, err)
			os.Exit(1)
		}
		if kPort == "" || kPort == "0" {
			glog.Errorf("Invalid Kafka port in address %q", broker)
			os.Exit(1)
		}
	}

	// Start Kafka consumer - this will start reading from topics and writing to BatchChannels.
	kafkaCfg := kafka_consumer.KafkaConsumerConfig{
		Brokers:        brokers,
		ConsumerGroups: []string{"gobmp_route_validator"},
		Topics: func() []string {
			topics := make([]string, len(topicProcessors))
			for i, tp := range topicProcessors {
				topics[i] = tp.TopicName
			}
			return topics
		}(),
	}
	consumer, err := kafka_consumer.NewKafkaConsumer(ctx, "gobmp_route_validator", "gobmp_route_validator_group", &kafkaCfg)
	if err != nil {
		glog.Errorf("failed to create Kafka consumer: %v", err)
		os.Exit(1)
	}
	consumer.Start()
	errCh := make(chan error, len(topicProcessors)) // Buffer for errors from all topic processors
	topicsDescr := consumer.GetTopics()

	for i, tp := range topicProcessors {
		go tp.ProcessFunc(ctx, tp.MsgChn)
		go process(ctx, topicsDescr[i].BatchChannel, tp.MsgChn, errCh)
	}
	// Wait for shutdown signal
	done := false
	for !done {
		select {
		case err := <-errCh:
			glog.Errorf("Error from topic processor: %v", err)
		case <-ctx.Done():
			done = true
		}
	}
	// Graceful shutdown: stop Kafka first, then let processors exit through context cancellation.
	glog.Info("Shutdown signal received, stopping Kafka consumer...")
	consumer.Stop()
	glog.Info("Kafka consumer stopped, stopping route validator...")
	glog.Info("Shutting down gobmp_route_validator...")
}

func routeTimestamp(raw string, fallback time.Time) time.Time {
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

func process(ctx context.Context, batchCh <-chan []kafka_consumer.Message, msgCh chan<- *kafka_consumer.ObservedKafkaMessage, errCh chan<- error) {
	for {
		select {
		case <-ctx.Done():
			glog.Info("shutdown signal received")
			return

		case batch, ok := <-batchCh:
			if !ok {
				glog.Info("batch channel closed")
				select {
				case errCh <- fmt.Errorf("batch channel closed"):
				case <-ctx.Done():
				}
				return
			}

			// Process each message individually so validation can acknowledge per message.
			for _, msg := range batch {
				if len(msg.Msg.Value) == 0 {
					msg.AckCh <- fmt.Errorf("empty message value") // Acknowledge message even if we fail to process it to avoid blocking the consumer
					select {
					case errCh <- fmt.Errorf("empty message value"):
					case <-ctx.Done():
						return
					}
					continue
				}
				ts := msg.Msg.Timestamp
				if ts.IsZero() {
					ts = time.Now()
				}
				select {
				case msgCh <- &kafka_consumer.ObservedKafkaMessage{
					Topic:     msg.Msg.Topic,
					Partition: msg.Msg.Partition,
					Offset:    msg.Msg.Offset,
					Timestamp: ts.UTC(),
					Raw:       msg.Msg.Value,
				}:
					select {
					case msg.AckCh <- nil: // Acknowledge message after sending to msgCh
					case <-ctx.Done():
						return
					}
				case <-ctx.Done():
					return
				}
			}
		}
	}
}
