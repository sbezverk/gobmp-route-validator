package kafka_consumer

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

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

func TestProcessMalformedMessagesAndContinues(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	topic := gobmptopics.UnicastMessageV4Topic
	batchCh := make(chan []sharedconsumer.Message, 1)
	msgCh := make(chan *commontypes.ObservedDelivery, 1)
	errCh := make(chan error, 1)
	nilMessageAck := make(chan error, 1)
	validMessageAck := make(chan error, 1)

	batchCh <- []sharedconsumer.Message{
		// A nil Sarama record must be acknowledged once and reported, without
		// preventing later records in the same batch from being delivered.
		{Msg: nil, AckCh: nilMessageAck},
		// An empty payload without an acknowledgement channel must be skipped
		// safely. There is no channel on which it could be acknowledged.
		{Msg: &sarama.ConsumerMessage{Topic: topic}, AckCh: nil},
		{Msg: &sarama.ConsumerMessage{Topic: topic, Value: []byte("valid")}, AckCh: validMessageAck},
	}

	var workers sync.WaitGroup
	workers.Add(1)
	done := make(chan struct{})
	go func() {
		process(ctx, batchCh, msgCh, errCh, &workers)
		close(done)
	}()

	select {
	case delivery := <-msgCh:
		if delivery == nil || delivery.Topic != topic || string(delivery.Raw) != "valid" {
			t.Fatalf("got delivery %#v, want the valid record", delivery)
		}
		if delivery.AckCh == nil {
			t.Fatal("valid delivery has nil AckCh")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("valid record was not delivered after malformed records")
	}

	select {
	case err := <-errCh:
		if err == nil || err.Error() != "nil message received" {
			t.Fatalf("got error %v, want nil message received", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("nil Sarama record error was not reported")
	}

	select {
	case err := <-nilMessageAck:
		if err != nil {
			t.Fatalf("nil Sarama record acknowledgement = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("nil Sarama record was not acknowledged")
	}

	// Complete the valid delivery so the upstream consumer can release it.
	validMessageAck <- nil
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("process worker did not exit after cancellation")
	}
	workers.Wait()
}

func TestTempProcFuncAcknowledgesNilObservedMessageAndContinues(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	topic := gobmptopics.UnicastMessageV4Topic
	msgCh := make(chan *commontypes.ObservedDelivery, 4)
	observedAck := make(chan error, 1)
	validAck := make(chan error, 1)
	decoded := make(chan *commontypes.InspectionEnvelope, 1)

	msgCh <- nil
	msgCh <- &commontypes.ObservedDelivery{ObservedKafkaMessage: &sharedconsumer.ObservedKafkaMessage{Topic: topic}}
	msgCh <- &commontypes.ObservedDelivery{AckCh: observedAck}
	msgCh <- &commontypes.ObservedDelivery{
		ObservedKafkaMessage: &sharedconsumer.ObservedKafkaMessage{Topic: topic, Raw: []byte("valid")},
		AckCh:                validAck,
	}
	close(msgCh)

	var workers sync.WaitGroup
	workers.Add(1)
	done := make(chan struct{})
	go func() {
		tempProcFunc(ctx, msgCh,
			afisafiprocessor.AfiSafiProcessorRegistryType{topic: testDecoder{}},
			func(_ context.Context, env *commontypes.InspectionEnvelope, complete func(error), _ map[string]any) error {
				decoded <- env
				complete(nil)
				return nil
			}, &workers)
		close(done)
	}()

	select {
	case env := <-decoded:
		if env == nil || env.Route == nil || env.Route.Prefix != "192.0.2.0" {
			t.Fatalf("got envelope %#v, want decoded route", env)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("valid delivery was not handled after malformed wrappers")
	}
	for name, ackCh := range map[string]<-chan error{"nil observed message": observedAck, "valid message": validAck} {
		select {
		case err := <-ackCh:
			if err != nil {
				t.Errorf("%s acknowledgement = %v, want nil", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s was not acknowledged", name)
		}
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("validation worker did not exit after input channel closed")
	}
	workers.Wait()
}
