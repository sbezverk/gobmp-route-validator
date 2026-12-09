package kafka_consumer

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/IBM/sarama"
	afisafiprocessor "github.com/sbezverk/gobmp-route-validator/pkg/afisafi_processor"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	gobmptopics "github.com/sbezverk/gobmp/pkg/kafka"
	sharedconsumer "github.com/sbezverk/tools/kafka_consumer"
)

type testKafkaConsumer struct {
	sharedconsumer.KafkaConsumer
	topics []sharedconsumer.TopicDescr
	stops  atomic.Int32
}

func (*testKafkaConsumer) Start()                                   {}
func (c *testKafkaConsumer) Stop()                                  { c.stops.Add(1) }
func (c *testKafkaConsumer) GetTopics() []sharedconsumer.TopicDescr { return c.topics }

type testDecoder struct{}

func (testDecoder) GetRouteToInspect([]byte) (*commontypes.RouteToInspect, error) {
	return &commontypes.RouteToInspect{Prefix: "192.0.2.0"}, nil
}

func TestConsumerCompletionAndShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		topic := gobmptopics.UnicastMessageV4Topic
		batch := make(chan []sharedconsumer.Message)
		shared := &testKafkaConsumer{topics: []sharedconsumer.TopicDescr{
			{Name: topic, BatchChannel: batch},
			{Name: gobmptopics.UnicastMessageV6Topic, BatchChannel: make(chan []sharedconsumer.Message)},
		}}
		type handlerCall struct {
			envelope *commontypes.InspectionEnvelope
			complete func(error)
			metadata map[string]any
		}
		calls := make(chan handlerCall)
		release := make(chan struct{})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		kc := &kafkaConsumer{
			ctx: ctx, cancelFunc: cancel, consumer: shared,
			afisafiProcessor: afisafiprocessor.AfiSafiProcessorRegistryType{topic: testDecoder{}},
			handlerFunc: func(_ context.Context, env *commontypes.InspectionEnvelope, complete func(error), metadata map[string]any) error {
				calls <- handlerCall{env, complete, metadata}
				if metadata["offset"] == int64(42) {
					<-release
				}
				return nil
			},
		}
		if err := kc.Start(); err != nil {
			t.Fatal(err)
		}
		firstAck, secondAck := make(chan error, 1), make(chan error, 1)
		raw := []byte(`{"prefix":"192.0.2.0"}`)
		batch <- []sharedconsumer.Message{
			{Msg: &sarama.ConsumerMessage{Topic: topic, Partition: 2, Offset: 41, Value: raw}, AckCh: firstAck},
			{Msg: &sarama.ConsumerMessage{Topic: topic, Partition: 2, Offset: 42, Value: raw}, AckCh: secondAck},
		}
		first, second := <-calls, <-calls
		if first.metadata["topic"] != topic || first.metadata["partition"] != int32(2) ||
			first.metadata["offset"] != int64(41) || string(first.envelope.Raw) != string(raw) {
			t.Errorf("handler received metadata %v and raw %s", first.metadata, first.envelope.Raw)
		}

		failed := errors.New("delivery failed")
		second.complete(failed)
		first.complete(nil)
		if got := <-secondAck; got != failed {
			t.Errorf("second delivery got %v, want %v", got, failed)
		}
		if got := <-firstAck; got != nil {
			t.Errorf("first delivery got %v, want nil", got)
		}

		stopped := make(chan error, 2)
		go func() { stopped <- kc.Stop() }()
		<-ctx.Done()
		synctest.Wait()
		if len(stopped) != 0 {
			t.Error("Stop returned with the second handler still running")
		}
		go func() { stopped <- kc.Stop() }()
		close(release)
		for range 2 {
			if err := <-stopped; err != nil {
				t.Error(err)
			}
		}
		if got := shared.stops.Load(); got != 1 {
			t.Errorf("underlying Stop called %d times, want 1", got)
		}
	})
}
