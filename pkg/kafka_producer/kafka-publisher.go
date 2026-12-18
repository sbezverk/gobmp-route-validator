package kafka_producer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/golang/glog"
	"github.com/sbezverk/gobmp-route-validator/internal/kafkaconfig"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp-route-validator/pkg/pub"
)

var (
	brockerConnectTimeout = 120 * time.Second
	topicCreateTimeout    = 1 * time.Second
	// adminRetryMax controls sarama ClusterAdmin retry attempts. Exposed as a
	// var so tests can set it to 0 for fast failure without network retries.
	adminRetryMax = 120
	// netReadTimeout sets the TCP read deadline for sarama connections.
	// Defaults to sarama's built-in 30s. Tests set a short value so that
	// an unresponsive mock broker causes a fast read-timeout rather than hanging.
	netReadTimeout = 30 * time.Second
)

// TODO: Consider making the topic prefix configurable via publisher options.
const (
	defaultKafkaTpRetnTimeMs = "900000" // 15 minutes in ms
)

const (
	UnicastMessageV4Topic = "gobmp.validated.unicast_prefix_v4"
	UnicastMessageV6Topic = "gobmp.validated.unicast_prefix_v6"
	L3vpnMessageV4Topic   = "gobmp.validated.l3vpn_v4"
	L3vpnMessageV6Topic   = "gobmp.validated.l3vpn_v6"
)

// TopicSpec describes the options used to create a Kafka topic.
// Nil or empty ConfigEntries leaves topic configuration at broker defaults.
type TopicSpec struct {
	Name              string
	NumPartitions     int32
	ReplicationFactor int16
	ConfigEntries     map[string]string
}

type MessageMetadata struct {
	SourceTopic     string
	SourcePartition int32
	SourceOffset    int64
	OnDelivery      func(error)
}

var _ pub.Publisher = &publisher{}

type publisher struct {
	clusterAdmin sarama.ClusterAdmin
	config       *sarama.Config
	producer     sarama.AsyncProducer
	doneCh       chan struct{}
	stopOnce     sync.Once
	topicPrefix  string
	ctx          context.Context
	topicsMap    map[string]string
}

func (p *publisher) Start() error {
	go func() {
		defer close(p.doneCh)
		successes := p.producer.Successes()
		failures := p.producer.Errors()
		for successes != nil || failures != nil {
			select {
			case err, ok := <-failures:
				if !ok {
					failures = nil
					continue
				}
				if err != nil {
					if err.Msg != nil {
						if err.Msg.Metadata != nil {
							if meta, ok := err.Msg.Metadata.(*MessageMetadata); ok {
								glog.Errorf("failed to produce message: output_topic=%s source_topic=%s source_partition=%d source_offset=%d: %v",
									err.Msg.Topic, meta.SourceTopic, meta.SourcePartition, meta.SourceOffset, err.Err)
								if meta.OnDelivery != nil {
									meta.OnDelivery(err.Err)
								}
							}
						} else {
							glog.Errorf("failed to produce message: %v", err.Err)
						}
					}
				}
			case msg, ok := <-successes:
				if !ok {
					successes = nil
					continue
				}
				// message successfully produced
				if msg.Metadata != nil {
					if meta, ok := msg.Metadata.(*MessageMetadata); ok {
						glog.Infof("message produced: output_topic=%s partition=%d offset=%d source_topic=%s source_partition=%d source_offset=%d",
							msg.Topic, msg.Partition, msg.Offset, meta.SourceTopic, meta.SourcePartition, meta.SourceOffset)
						if meta.OnDelivery != nil {
							meta.OnDelivery(nil)
						}

					}
				}
			}
		}
	}()

	return nil
}

func (p *publisher) messageKey(topic string, partition int32, offset int64) string {
	var str strings.Builder
	str.WriteString(topic)
	str.WriteString("::")
	str.WriteString(strconv.FormatInt(int64(partition), 10))
	str.WriteString("::")
	str.WriteString(strconv.FormatInt(offset, 10))

	return str.String()
}

func (p *publisher) Enqueue(ctx context.Context, event *commontypes.ValidationEvent, onDelivery func(error)) error {
	if event == nil {
		return errors.New("event is nil")
	}
	if event.Metadata == nil {
		return errors.New("event metadata is nil")
	}
	topic, ok := event.Metadata["topic"].(string)
	if !ok {
		return errors.New("missing topic in event metadata")
	}
	partition, ok := event.Metadata["partition"].(int32)
	if !ok {
		return errors.New("missing partition in event metadata")
	}
	offset, ok := event.Metadata["offset"].(int64)
	if !ok {
		return errors.New("missing offset in event metadata")
	}
	key := p.messageKey(topic, partition, offset)

	msg, err := json.Marshal(event)
	if err != nil {
		return err
	}

	meta := &MessageMetadata{
		SourceTopic:     topic,
		SourcePartition: int32(partition),
		SourceOffset:    offset,
		OnDelivery:      onDelivery,
	}
	pubTopic, ok := p.topicsMap[topic]
	if !ok {
		return fmt.Errorf("topic %q not found in topics map", topic)
	}

	var k sarama.Encoder
	var m sarama.Encoder
	k = sarama.StringEncoder(key)
	m = sarama.ByteEncoder(msg)
	select {
	case p.producer.Input() <- &sarama.ProducerMessage{
		Topic:    pubTopic,
		Key:      k,
		Value:    m,
		Metadata: meta,
	}:
	case <-ctx.Done():
		return ctx.Err()
	}

	return nil
}

// Stop waits for queued messages to finish delivery or fail before releasing
// the admin client. Call it after all Enqueue calls have finished.
// Repeated and concurrent calls wait for the same complete shutdown.
// Completion follows Sarama's retry policy; no separate shutdown deadline applies.
func (p *publisher) Stop() {
	p.stopOnce.Do(func() {
		// Keep the result reader running so it can deliver callbacks for in-flight
		// messages. Sarama closes both result channels when shutdown finishes.
		p.producer.AsyncClose()
		<-p.doneCh
		if p.clusterAdmin != nil {
			if err := p.clusterAdmin.Close(); err != nil {
				glog.Errorf("failed to close Kafka cluster admin: %v", err)
			}
		}
	})
}

// NewKafkaPublisher instantiates a new Kafka publisher. When SkipTopicCreation
// is true, topics must already exist because startup skips Admin API topic
// creation and validation.
func NewKafkaPublisher(ctx context.Context, kConfig *Config, topicsMap map[string]string) (pub.Publisher, error) {
	glog.Infof("Initializing Kafka producer client")
	if kConfig == nil {
		return nil, errors.New("Kafka config is nil")
	}
	brokers, err := kafkaconfig.ParseBrokers(kConfig.ServerAddress)
	if err != nil {
		return nil, err
	}
	if err := validateTopicRetention(kConfig); err != nil {
		return nil, err
	}
	if glog.V(6) {
		sarama.Logger = log.New(os.Stdout, "[sarama]      ", log.LstdFlags)
	}
	config := sarama.NewConfig()
	config.ClientID = "gobmp-route-validator-producer" + "_" + strconv.Itoa(rand.Intn(1000))
	config.Producer.Return.Successes = true
	config.Producer.Return.Errors = true
	config.Admin.Retry.Max = adminRetryMax
	config.Admin.Retry.Backoff = time.Second
	config.Metadata.Retry.Max = 300
	config.Metadata.Retry.Backoff = time.Second * 10
	config.Net.ReadTimeout = netReadTimeout
	config.Version = sarama.V3_0_0_0

	if kConfig.TLS {
		tlsConfig, err := newTLSConfig(kConfig.CAFile)
		if err != nil {
			glog.Errorf("failed to build TLS config with error: %+v", err)
			return nil, err
		}
		config.Net.TLS.Enable = true
		config.Net.TLS.Config = tlsConfig
		glog.V(5).Infof("Kafka TLS enabled (ca: %q)", kConfig.CAFile)
	}

	var (
		ca                    sarama.ClusterAdmin
		adminOwnedByPublisher bool
	)
	defer func() {
		if ca != nil && !adminOwnedByPublisher {
			_ = ca.Close()
		}
	}()
	if !kConfig.SkipTopicCreation {
		ca, err = sarama.NewClusterAdmin(brokers, config)
		if err != nil {
			glog.Errorf("failed to create cluster admin: %+v", err)
			return nil, err
		}
		cb, err := waitForControllerBrokerConnection(ca, config, brockerConnectTimeout)
		if err != nil {
			glog.Errorf("failed to open connection to the controller broker with error: %+v\n", err)
			return nil, err
		}
		glog.V(5).Infof("Connected to controller broker: %s id: %d\n", cb.Addr(), cb.ID())
		_ = cb.Close()
		for _, t := range topicsMap {
			spec := &TopicSpec{
				Name:              t,
				NumPartitions:     1,
				ReplicationFactor: 1,
				ConfigEntries:     map[string]string{"retention.ms": kConfig.TopicRetentionTimeMs},
			}
			if err := ensureTopic(ca, topicCreateTimeout, spec); err != nil {
				glog.Errorf("New Kafka publisher failed to ensure requested topics with error: %+v", err)
				return nil, err
			}
		}
	} else {
		glog.Infof("Kafka topic creation skipped; topics must be pre-created before publishing")
	}
	producer, err := sarama.NewAsyncProducer(brokers, config)
	if err != nil {
		glog.Errorf("New Kafka publisher failed to start new async producer with error: %+v", err)
		return nil, err
	}
	glog.V(5).Infof("Initialized Kafka Async producer")
	doneCh := make(chan struct{})

	adminOwnedByPublisher = true
	return &publisher{
		doneCh:       doneCh,
		clusterAdmin: ca,
		config:       config,
		producer:     producer,
		topicPrefix:  kConfig.TopicPrefix,
		ctx:          ctx,
		topicsMap:    topicsMap,
	}, nil
}

func validateTopicRetention(kConfig *Config) error {
	if !kConfig.SkipTopicCreation {
		if kConfig.TopicRetentionTimeMs == "" {
			kConfig.TopicRetentionTimeMs = defaultKafkaTpRetnTimeMs
		}
		i, err := strconv.Atoi(kConfig.TopicRetentionTimeMs)
		if err != nil {
			return err
		}
		if i < -1 {
			return fmt.Errorf("kafka topic retention time can not be less than 0")
		}
	}

	return nil
}

func ensureTopic(ca sarama.ClusterAdmin, timeout time.Duration, spec *TopicSpec) error {
	if ca == nil {
		return errors.New("nil ClusterAdmin provided")
	}
	if spec == nil {
		return errors.New("nil TopicSpec provided")
	}
	topicDetail := &sarama.TopicDetail{
		NumPartitions:     spec.NumPartitions,
		ReplicationFactor: spec.ReplicationFactor,
		ConfigEntries:     make(map[string]*string, len(spec.ConfigEntries)),
	}
	for key, value := range spec.ConfigEntries {
		topicDetail.ConfigEntries[key] = &value
	}

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	tout := time.NewTimer(timeout)
	defer tout.Stop()
	for {
		err := ca.CreateTopic(spec.Name, topicDetail, false)
		if errors.Is(err, sarama.ErrIncompleteResponse) {
			return err
		}
		if errors.Is(err, sarama.ErrTopicAlreadyExists) || errors.Is(err, sarama.ErrNoError) {
			return nil
		}
		if !errors.Is(err, sarama.ErrRequestTimedOut) {
			return err
		}
		select {
		case <-ticker.C:
			continue
		case <-tout.C:
			return fmt.Errorf("timeout waiting for topic %s", spec.Name)
		}
	}
}

func waitForControllerBrokerConnection(ca sarama.ClusterAdmin, config *sarama.Config, timeout time.Duration) (*sarama.Broker, error) {
	if ca == nil {
		return nil, errors.New("nil ClusterAdmin provided")
	}
	ticker := time.NewTicker(10 * time.Second)
	tout := time.NewTimer(timeout)
	defer func() {
		ticker.Stop()
		tout.Stop()
	}()
	cb, err := ca.Controller()
	if err != nil {
		return nil, err
	}
	if cb == nil {
		return nil, errors.New("nil controller broker returned")
	}
	for {
		if err := cb.Open(config); err == nil {
			if ok, err := cb.Connected(); err != nil {
				glog.Errorf("failed to connect to the controller broker with error: %+v, will retry in 10 seconds", err)
			} else {
				if ok {
					return cb, nil
				} else {
					glog.Errorf("kafka controller broker %s is not ready yet, will retry in 10 seconds", cb.Addr())
				}
			}
		} else {
			if errors.Is(err, sarama.ErrAlreadyConnected) {
				return cb, nil
			}
		}
		select {
		case <-ticker.C:
			continue
		case <-tout.C:
			return nil, fmt.Errorf("timeout waiting for the connection to the broker %s", cb.Addr())
		}
	}

}
