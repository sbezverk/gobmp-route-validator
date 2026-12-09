package main

import (
	"maps"
	"testing"

	gobmptopics "github.com/sbezverk/gobmp/pkg/kafka"
)

func TestBuildTopicRoutes(t *testing.T) {
	inputs := []string{gobmptopics.UnicastMessageV4Topic, gobmptopics.UnicastMessageV6Topic}
	for _, tt := range []struct {
		name, inputPrefix, outputPrefix string
		want                            map[string]string
	}{
		{
			name: "unprefixed",
			want: map[string]string{
				"gobmp.parsed.unicast_prefix_v4": "gobmp.validated.unicast_prefix_v4",
				"gobmp.parsed.unicast_prefix_v6": "gobmp.validated.unicast_prefix_v6",
			},
		},
		{
			name: "separate prefixes", inputPrefix: "lab.eu", outputPrefix: "sink.eu.",
			want: map[string]string{
				"lab.eu.gobmp.parsed.unicast_prefix_v4": "sink.eu.gobmp.validated.unicast_prefix_v4",
				"lab.eu.gobmp.parsed.unicast_prefix_v6": "sink.eu.gobmp.validated.unicast_prefix_v6",
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := buildTopicRoutes(tt.inputPrefix, tt.outputPrefix, inputs)
			if err != nil || !maps.Equal(got, tt.want) {
				t.Fatalf("buildTopicRoutes() = %v, %v, want %v", got, err, tt.want)
			}
		})
	}

	for _, topic := range []string{"gobmp.validated.unicast_prefix_v4", "gobmp.parsed."} {
		if _, err := buildTopicRoutes("", "", []string{topic}); err == nil {
			t.Errorf("buildTopicRoutes accepted %q", topic)
		}
	}
}
