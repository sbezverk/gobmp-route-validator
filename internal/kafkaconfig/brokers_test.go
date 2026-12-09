package kafkaconfig

import (
	"slices"
	"testing"
)

func TestParseBrokers(t *testing.T) {
	addresses := " kafka-1:9091, kafka-2:9092, broker.invalid:1, 192.0.2.1:9094, [2001:db8::1]:65535 "
	want := []string{"kafka-1:9091", "kafka-2:9092", "broker.invalid:1", "192.0.2.1:9094", "[2001:db8::1]:65535"}
	got, err := ParseBrokers(addresses)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("ParseBrokers() = %v, %v, want %v", got, err, want)
	}
}

func TestParseBrokersRejectsInvalidAddresses(t *testing.T) {
	for _, address := range []string{
		"", ",", "kafka-1:9091,", "kafka-1", ":9091", "kafka-1:",
		"kafka-1:kafka", "kafka-1:-1", "kafka-1:0", "kafka-1:65536", "2001:db8::1:9091",
	} {
		t.Run(address, func(t *testing.T) {
			if got, err := ParseBrokers(address); err == nil || got != nil {
				t.Errorf("ParseBrokers(%q) = %v, %v, want no brokers and an error", address, got, err)
			}
		})
	}
}
