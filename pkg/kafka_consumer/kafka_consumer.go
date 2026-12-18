package kafka_consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	statsserver "github.com/sbezverk/tools/stats_server"

	"github.com/golang/glog"
	"github.com/sbezverk/gobmp-route-validator/internal/kafkaconfig"
	afisafiprocessor "github.com/sbezverk/gobmp-route-validator/pkg/afisafi_processor"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp-route-validator/pkg/consumer"
	"github.com/sbezverk/gobmp-route-validator/pkg/validator"
	gobmptopics "github.com/sbezverk/gobmp/pkg/kafka"

	"github.com/sbezverk/tools/kafka_consumer"
	kafka_std_consumer "github.com/sbezverk/tools/kafka_consumer"
)

var _ consumer.Consumer = &kafkaConsumer{}

func (kc *kafkaConsumer) Stop() error {
	kc.once.Do(func() {
		kc.cancelFunc()
		kc.consumer.Stop()

		kc.workers.Wait()
	})

	return nil
}

func (kc *kafkaConsumer) Start() error {
	kc.consumer.Start()

	processorFunc := func(
		ctx context.Context,
		msgChan <-chan *commontypes.ObservedDelivery,
	) {
		// nil will be replaced with handler function
		tempProcFunc(ctx, msgChan, kc.afisafiProcessor, kc.handlerFunc, &kc.workers)
	}

	topicProcessors := []commontypes.TopicProcessor{
		{
			TopicName:   gobmptopics.UnicastMessageV4Topic,
			MsgChn:      make(chan *commontypes.ObservedDelivery, 1000),
			ProcessFunc: processorFunc,
		},
		{
			TopicName:   gobmptopics.UnicastMessageV6Topic,
			MsgChn:      make(chan *commontypes.ObservedDelivery, 1000),
			ProcessFunc: processorFunc,
		},
	}
	topicsDescr := kc.consumer.GetTopics()

	for i, tp := range topicProcessors {
		kc.workers.Add(2)
		go tp.ProcessFunc(kc.ctx, tp.MsgChn)
		go process(kc.ctx, topicsDescr[i].BatchChannel, tp.MsgChn, kc.errCh, &kc.workers)
	}
	return nil
}

func (kc *kafkaConsumer) GetErrC() <-chan error {
	return kc.errCh
}

type kafkaConsumer struct {
	workers          sync.WaitGroup
	ctx              context.Context
	errCh            chan error
	validators       []validator.RouteValidator
	afisafiProcessor afisafiprocessor.AfiSafiProcessorRegistryType
	consumer         kafka_std_consumer.KafkaConsumer
	cancelFunc       context.CancelFunc
	handlerFunc      validator.Handler
	once             sync.Once
}

func NewKafkaConsumer(
	ctx context.Context,
	kafkaAddr string,
	afisafiProcessor afisafiprocessor.AfiSafiProcessorRegistryType,
	statsSrv statsserver.StatsServer,
	handlerFunc validator.Handler) (consumer.Consumer, error) {

	if handlerFunc == nil {
		return nil, fmt.Errorf("handler function cannot be nil")
	}
	brokers, err := kafkaconfig.ParseBrokers(kafkaAddr)
	if err != nil {
		return nil, err
	}

	kafkaCfg := kafka_std_consumer.KafkaConsumerConfig{
		Brokers:        brokers,
		ConsumerGroups: []string{"gobmp_route_validator"},
		Topics: []string{
			gobmptopics.UnicastMessageV4Topic,
			gobmptopics.UnicastMessageV6Topic,
		},
	}
	consumer, err := kafka_std_consumer.NewKafkaConsumerWithOpts(
		ctx,
		"gobmp_route_validator",
		"gobmp_route_validator_group",
		&kafkaCfg,
		kafka_consumer.WithReliableDelivery(true))
	if err != nil {
		return nil, fmt.Errorf("failed to create Kafka consumer: %v", err)
	}
	kafkaStats := &kafkaStats{consumer: consumer, topics: consumer.GetTopics()}
	if err := statsSrv.RegisterStatsProvider("kafka-consumer", kafkaStats); err != nil {
		return nil, fmt.Errorf("failed to register Kafka stats provider: %v", err)
	}

	cancelCtx, cancelFunc := context.WithCancel(ctx)
	return &kafkaConsumer{
		ctx:              cancelCtx,
		afisafiProcessor: afisafiProcessor,
		consumer:         consumer,
		cancelFunc:       cancelFunc,
		errCh:            make(chan error, 1),
		handlerFunc:      handlerFunc,
	}, nil
}

func tempProcFunc(ctx context.Context, msgChan <-chan *commontypes.ObservedDelivery, afisafiProcessor afisafiprocessor.AfiSafiProcessorRegistryType, handler validator.Handler, workers *sync.WaitGroup) {
	defer workers.Done()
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
			if msg == nil {
				glog.Warningf("nil message received")
				continue
			}
			if msg.AckCh == nil {
				glog.Warningf("cannot acknowledge message: AckCh is nil")
				continue
			}
			complete := func(err error) {
				if msg.AckCh == nil {
					glog.Warningf("cannot acknowledge message: AckCh is nil")
					return
				}
				select {
				case msg.AckCh <- err:
				case <-ctx.Done():
				}
			}
			if msg.ObservedKafkaMessage == nil {
				glog.Warningf("nil observed Kafka message received")
				complete(nil)
				continue
			}
			typedMsg, ok := afisafiProcessor[msg.Topic]
			if !ok {
				glog.Warningf("no AfiSafi processor found for topic %q", msg.Topic)
				complete(nil)
				continue
			}
			route, err := typedMsg.GetRouteToInspect(msg.Raw)
			if err != nil {
				if !errors.Is(err, commontypes.ErrMessagePrefixEmpty) &&
					!errors.Is(err, commontypes.ErrMessageBaseAttrsEmpty) &&
					!errors.Is(err, commontypes.ErrMessageInvalidRouteAction) {
					glog.Errorf("failed to process message with error: %v", err)
				}
				complete(nil)
				continue
			}
			if route == nil {
				// Valid case as a route might be a withdrawal or not relevant for inspection
				complete(nil)
				continue
			}
			if glog.V(9) {
				b, _ := json.Marshal(route)
				glog.Infof("Received message from topic %q: route: %s", msg.Topic, string(b))
			}
			env := &commontypes.InspectionEnvelope{
				Route: route,
				Raw:   msg.Raw,
			}
			// Instead of calling validators directly, route and corresponding metadat will be passed to Handle func
			if handler != nil {
				err := handler(ctx, env, complete, map[string]any{
					"topic":     msg.Topic,
					"offset":    msg.Offset,
					"partition": msg.Partition,
				})
				if err != nil {
					complete(err)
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

func ackMsg(AckCh chan error, errCh chan<- error, ctx context.Context, errMsg string) {
	if AckCh != nil {
		select {
		case AckCh <- nil:
		case <-ctx.Done():
			return
		}
	}
	select {
	case errCh <- func() error {
		if len(errMsg) > 0 {
			return fmt.Errorf("%s", errMsg)
		} else {
			return nil
		}
	}():
	case <-ctx.Done():
		return
	}
}

func process(ctx context.Context, batchCh <-chan []kafka_std_consumer.Message, msgCh chan<- *commontypes.ObservedDelivery, errCh chan<- error, workers *sync.WaitGroup) {
	defer workers.Done()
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
				if msg.AckCh == nil {
					glog.Warningf("cannot acknowledge message: AckCh is nil")
					continue
				}
				if msg.Msg == nil {
					ackMsg(msg.AckCh, errCh, ctx, "nil message received")
					glog.Warningf("nil message received")
					continue
				}
				if len(msg.Msg.Value) == 0 {
					glog.Warningf("empty message value for topic %q partition %d offset %d", msg.Msg.Topic, msg.Msg.Partition, msg.Msg.Offset)
					ackMsg(msg.AckCh, errCh, ctx, "empty message value")
					continue
				}
				ts := msg.Msg.Timestamp
				if ts.IsZero() {
					ts = time.Now()
				}
				select {
				case msgCh <- &commontypes.ObservedDelivery{
					ObservedKafkaMessage: &kafka_std_consumer.ObservedKafkaMessage{
						Topic:     msg.Msg.Topic,
						Partition: msg.Msg.Partition,
						Offset:    msg.Msg.Offset,
						Timestamp: ts.UTC(),
						Raw:       msg.Msg.Value,
					},
					AckCh: msg.AckCh,
				}:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}
