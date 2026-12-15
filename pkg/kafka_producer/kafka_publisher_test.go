package kafka_producer

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/IBM/sarama"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
)

type testAsyncProducer struct {
	sarama.AsyncProducer
	input     chan *sarama.ProducerMessage
	successes chan *sarama.ProducerMessage
	failures  chan *sarama.ProducerError
	closing   chan struct{}
}

func (p *testAsyncProducer) Input() chan<- *sarama.ProducerMessage     { return p.input }
func (p *testAsyncProducer) Successes() <-chan *sarama.ProducerMessage { return p.successes }
func (p *testAsyncProducer) Errors() <-chan *sarama.ProducerError      { return p.failures }
func (p *testAsyncProducer) AsyncClose()                               { close(p.closing) }

const (
	testInputTopic  = "lab.gobmp.parsed.unicast_prefix_v4"
	testOutputTopic = "sink.gobmp.validated.unicast_prefix_v4"
)

func testEvent(offset int64) *commontypes.ValidationEvent {
	return &commontypes.ValidationEvent{
		Raw: json.RawMessage(`{"prefix":"192.0.2.0"}`),
		Metadata: map[string]any{
			"topic": testInputTopic, "partition": int32(2), "offset": offset,
		},
	}
}

func TestPublisherDrainsDeliveryCallbacks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broker := &testAsyncProducer{
			input:     make(chan *sarama.ProducerMessage, 2),
			successes: make(chan *sarama.ProducerMessage),
			failures:  make(chan *sarama.ProducerError),
			closing:   make(chan struct{}),
		}
		p := &publisher{
			producer: broker, doneCh: make(chan struct{}),
			topicsMap: map[string]string{testInputTopic: testOutputTopic},
		}
		if err := p.Start(); err != nil {
			t.Fatal(err)
		}
		results := [2]chan error{make(chan error, 1), make(chan error, 1)}
		for i, result := range results {
			if err := p.Enqueue(t.Context(), testEvent(int64(i)+41), func(err error) {
				result <- err
			}); err != nil {
				t.Fatal(err)
			}
		}

		first, second := <-broker.input, <-broker.input
		for _, msg := range []*sarama.ProducerMessage{first, second} {
			if msg.Topic != testOutputTopic {
				t.Errorf("message topic = %q, want %q", msg.Topic, testOutputTopic)
			}
		}
		meta, ok := first.Metadata.(*MessageMetadata)
		if !ok {
			t.Fatalf("message metadata = %T, want *MessageMetadata", first.Metadata)
		}
		if meta.SourceTopic != testInputTopic || meta.SourcePartition != 2 || meta.SourceOffset != 41 {
			t.Errorf("source metadata = (%q, %d, %d), want (%q, 2, 41)",
				meta.SourceTopic, meta.SourcePartition, meta.SourceOffset, testInputTopic)
		}
		key, err := first.Key.Encode()
		if err != nil || string(key) != testInputTopic+"::2::41" {
			t.Errorf("message key = %q, %v", key, err)
		}
		value, err := first.Value.Encode()
		if err != nil {
			t.Fatal(err)
		}
		var event commontypes.ValidationEvent
		if err := json.Unmarshal(value, &event); err != nil {
			t.Fatal(err)
		}
		if event.Metadata["topic"] != testInputTopic || string(event.Raw) != string(testEvent(41).Raw) {
			t.Errorf("published event lost source metadata or raw message: %s", value)
		}

		stopped := make(chan struct{})
		go func() {
			p.Stop()
			close(stopped)
		}()
		<-broker.closing

		rejected := errors.New("broker rejected the message")
		broker.failures <- &sarama.ProducerError{Msg: second, Err: rejected}
		close(broker.failures)
		synctest.Wait()
		select {
		case <-stopped:
			t.Error("Stop returned with the success channel still open")
		default:
		}
		broker.successes <- first
		close(broker.successes)
		<-stopped
		for i, want := range []error{nil, rejected} {
			select {
			case got := <-results[i]:
				if got != want {
					t.Errorf("callback %d returned %v, want %v", i, got, want)
				}
			default:
				t.Errorf("callback %d was not invoked", i)
			}
		}
		p.Stop()
	})
}

func TestEnqueueRejection(t *testing.T) {
	p := &publisher{
		producer:  &testAsyncProducer{input: make(chan *sarama.ProducerMessage)},
		topicsMap: map[string]string{testInputTopic: testOutputTopic},
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	onDelivery := func(error) { t.Error("rejected submission invoked its delivery callback") }
	if err := p.Enqueue(ctx, testEvent(41), onDelivery); !errors.Is(err, context.Canceled) {
		t.Errorf("Enqueue with canceled context returned %v", err)
	}
	event := testEvent(41)
	event.Metadata["topic"] = "unknown"
	if err := p.Enqueue(ctx, event, onDelivery); err == nil || errors.Is(err, context.Canceled) {
		t.Errorf("Enqueue for an unknown topic returned %v", err)
	}
}

func TestValidateTopicRetention(t *testing.T) {
	for _, tt := range []struct {
		name, retention, want string
		skip, wantErr         bool
	}{
		{name: "default", want: "900000"},
		{name: "explicit", retention: "60000", want: "60000"},
		{name: "unlimited", retention: "-1", want: "-1"},
		{name: "too small", retention: "-2", wantErr: true},
		{name: "invalid", retention: "bad", wantErr: true},
		{name: "skip topic creation", retention: "bad", want: "bad", skip: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			config := Config{
				TopicRetentionTimeMs: tt.retention,
				SkipTopicCreation:    tt.skip,
			}
			if err := validateTopicRetention(&config); (err != nil) != tt.wantErr {
				t.Fatalf("validateTopicRetention() returned %v, want error %t", err, tt.wantErr)
			}
			if !tt.wantErr && config.TopicRetentionTimeMs != tt.want {
				t.Errorf("retention = %q, want %q", config.TopicRetentionTimeMs, tt.want)
			}
		})
	}
}
