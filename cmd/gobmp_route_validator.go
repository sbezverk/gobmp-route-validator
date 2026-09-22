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
	statsserver "github.com/sbezverk/tools/stats_server"

	"github.com/sbezverk/gobmp-route-validator/pkg/aspa"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp-route-validator/pkg/rpki"
	"github.com/sbezverk/gobmp-route-validator/pkg/snapshot"
	"github.com/sbezverk/gobmp-route-validator/pkg/validator"
	gobmptopics "github.com/sbezverk/gobmp/pkg/kafka"
	gobmpmessage "github.com/sbezverk/gobmp/pkg/message"
	"github.com/sbezverk/tools/kafka_consumer"
)

var (
	kafkaAddr      string
	rpkiEnabled    bool
	aspaEnabled    bool
	aspaURL        string
	statsSrvAddr   string
	syntheticAS    int
	isSyntheticSrc bool
	peerRole       string
)

const statsStartupCheckTimeout = 250 * time.Millisecond

func init() {
	flag.StringVar(&kafkaAddr, "kafka", "127.0.0.1:9092", "Kafka server address (default: 127.0.0.1:9092)")
	flag.BoolVar(&rpkiEnabled, "rpki", true, "Enable RPKI validation (default: true)")
	flag.BoolVar(&aspaEnabled, "aspa", true, "Enable ASPA validation (default: true)")
	flag.StringVar(&aspaURL, "aspa-url", "https://rpki-validator.ripe.net/json?exclude=routeOrigins&exclude=routerKeys", "Comma separated Routinator JSON URLs with ASPA data")
	flag.StringVar(&statsSrvAddr, "stats", ":8080", "Stats server address (default: :8080)")
	flag.IntVar(&syntheticAS, "synthetic-as", 0, "Synthetic AS number (default: 0)")
	flag.BoolVar(&isSyntheticSrc, "synthetic-src", false, "Enable synthetic source (default: false), when true then bgp updates are received from a non direct bgp source, example from bgpinjector")
	flag.StringVar(&peerRole, "peer-role", "unknown", "Peer role (default: unknown), used to specify the role of the BGP peer, accepted values are: `customer`, `provider`, `peer`, `routeserver`, `routeserverclient`, `complex`")
}

func tempProcFunc(ctx context.Context, msgChan <-chan *kafka_consumer.ObservedKafkaMessage, validators []validator.RouteValidator) {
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
				if m.Prefix == "" {
					continue
				}
				if m.BaseAttributes == nil {
					continue
				}
				route := &commontypes.RouteToInspect{
					Action:         m.Action,
					Prefix:         m.Prefix,
					PrefixLen:      int(m.PrefixLen),
					IsIPv4:         m.IsIPv4,
					OriginAS:       m.OriginAS,
					ASPath:         m.BaseAttributes.ASPath,
					ASPathSegments: m.BaseAttributes.ASPathSegments,
					PeerASN:        m.PeerASN,
					PeerIP:         net.ParseIP(m.PeerIP),
					PeerType:       m.PeerType,
					BMPSourceIP:    net.ParseIP(m.RouterIP),
					PathID:         m.PathID,
					Timestamp:      routeTimestamp(m.Timestamp, msg.Timestamp),
				}
				env := &commontypes.InspectionEnvelope{
					Topic:     msg.Topic,
					Partition: msg.Partition,
					Offset:    msg.Offset,
					Raw:       msg.Raw,
					Route:     route,
				}
				if glog.V(9) {
					glog.Infof("Received message from topic %s: %+v", msg.Topic, env.Route)
				}
				for _, validator := range validators {
					if validator != nil {
						result := validator.Validate(ctx, route)
						if result.State == "invalid" || result.State == "error" {
							glog.Warningf("calling %s validator for route: %+v, result: %+v", validator.Name(), route, result)
						} else if result.State != "valid" && result.State != "not_found" {
							if glog.V(5) && result.Reason != aspa.ValidationReasonNoAttestation && result.Reason != aspa.ValidationReasonRoleRequired {
								glog.Infof("calling %s validator for route: %+v, result: %+v", validator.Name(), route, result)
							}
						} else {
							if glog.V(9) {
								glog.Infof("calling %s validator for route: %+v, result: %+v", validator.Name(), route, result)
							}
						}
					}
				}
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

	statsSrv, err := statsserver.New(statsSrvAddr, time.Now().UTC())
	if err != nil {
		glog.Errorf("failed to instantiate stats server: %v", err)
		os.Exit(1)
	}
	statsSrvErrCh, err := startStatsServer(ctx, statsSrv)
	if err != nil {
		glog.Errorf("failed to start stats server: %v", err)
		os.Exit(1)
	}
	if isSyntheticSrc && syntheticAS == 0 {
		glog.Errorf("synthetic source is enabled but synthetic AS number is not provided, exiting")
		os.Exit(1)
	}
	if glog.V(5) {
		glog.Infof("stats server started: address=%s", statsSrv.Addr())
	}

	var rpkiValidator *rpki.Validator
	var aspaValidator *aspa.Validator
	var rpkiCfg rpki.ValidatorConfig
	var aspaCfg aspa.ValidatorConfig
	validators := []validator.RouteValidator{}

	if rpkiEnabled {
		rpkiCfg = rpki.ValidatorConfig{
			SnapshotConfig: snapshot.SourceConfig{
				Name:              "rpki-validator",
				SourceType:        "url",
				SourceFormat:      "json",
				SourceFile:        "/tmp/vrps.cache.json",
				SourceURLs:        []string{"https://rpki-validator.ripe.net/json"},
				LoadRetryInterval: 1 * time.Minute,
				RefreshInterval:   15 * time.Minute,
				FetchTimeout:      120 * time.Second,
				MaxResponseBytes:  256 * 1024 * 1024, // 256 MB
				RequireInitial:    true,
				StaleAfter:        1 * time.Hour,
				ExpireAfter:       24 * time.Hour,
			},
			LogInvalid: true,
			LogValid:   true,
		}
		if glog.V(5) {
			glog.Infof("RPKI config: enabled=%t source_type=%s source_format=%s vrp_file=%s vrp_urls=%v load_retry_interval=%s refresh_interval=%s fetch_timeout=%s max_response_bytes=%d require_initial=%t stale_after=%s expire_after=%s",
				rpkiEnabled, rpkiCfg.SnapshotConfig.SourceType, rpkiCfg.SnapshotConfig.SourceFormat, rpkiCfg.SnapshotConfig.SourceFile, rpkiCfg.SnapshotConfig.SourceURLs, rpkiCfg.SnapshotConfig.LoadRetryInterval,
				rpkiCfg.SnapshotConfig.RefreshInterval, rpkiCfg.SnapshotConfig.FetchTimeout, rpkiCfg.SnapshotConfig.MaxResponseBytes, rpkiCfg.SnapshotConfig.RequireInitial, rpkiCfg.SnapshotConfig.StaleAfter, rpkiCfg.SnapshotConfig.ExpireAfter)
		}
		if glog.V(5) {
			glog.Infof("initializing RPKI validator")
		}
		rpkiValidator, err = rpki.NewValidator(ctx, &rpkiCfg, statsSrv)
		if err != nil {
			glog.Errorf("failed to create RPKI validator: %v, rpki check will be disabled", err)
			rpkiEnabled = false
		} else {
			if glog.V(5) {
				glog.Infof("RPKI validator initialized")
			}
			validators = append(validators, &validator.RPKIRouteValidator{Validator: rpkiValidator})
		}
	}
	if aspaEnabled {
		aspaCfg = aspa.ValidatorConfig{
			SnapshotConfig: snapshot.SourceConfig{
				Name:              "aspa-validator",
				SourceType:        "url",
				SourceFormat:      "json",
				SourceFile:        "/tmp/aspa.cache.json",
				SourceURLs:        splitCSV(aspaURL),
				LoadRetryInterval: 1 * time.Minute,
				RefreshInterval:   15 * time.Minute,
				FetchTimeout:      120 * time.Second,
				MaxResponseBytes:  256 * 1024 * 1024,
				StaleAfter:        1 * time.Hour,
				ExpireAfter:       24 * time.Hour,
				RequireInitial:    true,
			},
			IsSyntheticSrc: isSyntheticSrc,
			SyntheticAS:    syntheticAS,
			LogInvalid:     true,
			LogValid:       true,
		}
		switch peerRole {
		case "customer":
			aspaCfg.Role = aspa.CustomerPeer
		case "provider":
			aspaCfg.Role = aspa.ProviderPeer
		case "peer":
			aspaCfg.Role = aspa.PeerPeer
		case "routeserver":
			aspaCfg.Role = aspa.RouteServerPeer
		case "routeserverclient":
			aspaCfg.Role = aspa.RouteServerClientPeer
		case "complex":
			aspaCfg.Role = aspa.ComplexPeer
		case "unknown":
			aspaCfg.Role = aspa.UnknownPeer
		default:
			glog.Errorf("unknown peer role: %s", peerRole)
			os.Exit(1)
		}
		if glog.V(5) {
			glog.Infof("ASPA config: enabled=%t source_type=%s source_format=%s source_file=%s source_urls=%v load_retry_interval=%s refresh_interval=%s fetch_timeout=%s max_response_bytes=%d require_initial=%t stale_after=%s expire_after=%s synthetic_src=%t synthetic_as=%d role=%s",
				aspaEnabled, aspaCfg.SnapshotConfig.SourceType, aspaCfg.SnapshotConfig.SourceFormat, aspaCfg.SnapshotConfig.SourceFile, aspaCfg.SnapshotConfig.SourceURLs, aspaCfg.SnapshotConfig.LoadRetryInterval,
				aspaCfg.SnapshotConfig.RefreshInterval, aspaCfg.SnapshotConfig.FetchTimeout, aspaCfg.SnapshotConfig.MaxResponseBytes, aspaCfg.SnapshotConfig.RequireInitial, aspaCfg.SnapshotConfig.StaleAfter, aspaCfg.SnapshotConfig.ExpireAfter,
				aspaCfg.IsSyntheticSrc, aspaCfg.SyntheticAS, aspaCfg.Role.String())
		}
		if glog.V(5) {
			glog.Infof("initializing ASPA validator")
		}
		aspaValidator, err = aspa.NewValidator(ctx, &aspaCfg, statsSrv)
		if err != nil {
			glog.Errorf("failed to create ASPA validator: %v, ASPA check will be disabled", err)
			aspaEnabled = false
		} else {
			if glog.V(5) {
				glog.Infof("ASPA validator initialized")
			}
			validators = append(validators, &validator.ASPARouteValidator{Validator: aspaValidator})
		}
	}

	processorFunc := func(
		ctx context.Context,
		msgChan <-chan *kafka_consumer.ObservedKafkaMessage,
	) {
		tempProcFunc(ctx, msgChan, validators)
	}

	topicProcessors := []commontypes.TopicProcessor{
		{
			TopicName:   gobmptopics.UnicastMessageV4Topic,
			MsgChn:      make(chan *kafka_consumer.ObservedKafkaMessage, 1000),
			ProcessFunc: processorFunc,
		},
		{
			TopicName:   gobmptopics.UnicastMessageV6Topic,
			MsgChn:      make(chan *kafka_consumer.ObservedKafkaMessage, 1000),
			ProcessFunc: processorFunc,
		},
	}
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
	consumer, err := kafka_consumer.NewKafkaConsumerWithOpts(
		ctx,
		"gobmp_route_validator",
		"gobmp_route_validator_group",
		&kafkaCfg,
		kafka_consumer.WithMaxMessageAge(5*time.Minute))
	if err != nil {
		glog.Errorf("failed to create Kafka consumer: %v", err)
		os.Exit(1)
	}
	kafkaStats := &kafkaStats{consumer: consumer, topics: consumer.GetTopics()}
	if err := statsSrv.RegisterStatsProvider("kafka-consumer", kafkaStats); err != nil {
		glog.Errorf("failed to register Kafka stats provider: %v", err)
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
		case err := <-statsSrvErrCh:
			if err != nil {
				glog.Errorf("stats server stopped with error: %v", err)
			} else {
				glog.Info("stats server stopped")
			}
			cancelCtx()
			done = true
		case <-ctx.Done():
			done = true
		}
	}
	// Graceful shutdown: stop Kafka first, then let processors exit through context cancellation.
	glog.Info("Shutdown signal received, stopping Kafka consumer...")
	consumer.Stop()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	if err := statsSrv.Shutdown(shutdownCtx); err != nil {
		glog.Errorf("failed to stop stats server: %v", err)
	}
	glog.Info("Kafka consumer stopped, stopping route validator...")
	glog.Info("Shutting down gobmp_route_validator...")
}

func splitCSV(raw string) []string {
	items := strings.Split(raw, ",")
	out := make([]string, 0, len(items))
	for _, item := range items {
		item = strings.TrimSpace(item)
		if item != "" {
			out = append(out, item)
		}
	}

	return out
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

func startStatsServer(ctx context.Context, statsSrv statsserver.StatsServer) (<-chan error, error) {
	if statsSrv == nil {
		return nil, fmt.Errorf("stats server is nil")
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- statsSrv.Start()
	}()

	timer := time.NewTimer(statsStartupCheckTimeout)
	defer timer.Stop()

	select {
	case err := <-errCh:
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("stats server stopped during startup")
	case <-timer.C:
		return errCh, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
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

var _ statsserver.StatsProvider = &kafkaStats{}

type kafkaStats struct {
	topics   []kafka_consumer.TopicDescr
	consumer kafka_consumer.KafkaConsumer
}

func (kc *kafkaStats) GetStatsJson() ([]byte, error) {
	if kc == nil || len(kc.topics) == 0 {
		return nil, fmt.Errorf("no topics available")
	}

	consumerStats := kc.consumer.GetConsumerStats()
	topicStats := make(map[string]*kafka_consumer.KafkaTopicStats)
	for _, topic := range kc.topics {
		if stats, ok := kc.consumer.GetTopicStats(topic.Name); ok {
			topicStats[topic.Name] = stats
		}
	}
	bConsumer, err := json.Marshal(consumerStats)
	if err != nil {
		return nil, err
	}
	bTopic, err := json.Marshal(topicStats)
	if err != nil {
		return nil, err
	}
	b := struct {
		Consumer json.RawMessage `json:"consumer"`
		Topics   json.RawMessage `json:"topics"`
	}{
		Consumer: bConsumer,
		Topics:   bTopic,
	}

	return json.Marshal(b)
}
