package kafkaconfig

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

// ParseBrokers parses comma-separated host:port addresses. Hostnames are passed
// through so the Kafka client can resolve them when it connects.
func ParseBrokers(addresses string) ([]string, error) {
	brokers := strings.Split(addresses, ",")
	for i, entry := range brokers {
		broker := strings.TrimSpace(entry)
		host, port, err := net.SplitHostPort(broker)
		if err != nil {
			return nil, fmt.Errorf("invalid Kafka broker %q (expected host:port): %w", broker, err)
		}
		if host == "" {
			return nil, fmt.Errorf("invalid Kafka broker %q: host is empty", broker)
		}
		if number, err := strconv.ParseUint(port, 10, 16); err != nil || number == 0 {
			return nil, fmt.Errorf("invalid Kafka broker %q: port must be a number from 1 to 65535", broker)
		}
		brokers[i] = broker
	}
	return brokers, nil
}
