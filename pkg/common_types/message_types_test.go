package commontypes

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestValidationOutcomeJSONCarriesErrorMessage(t *testing.T) {
	withError := ValidationOutcome{
		Validator: "aspa",
		State:     "invalid",
		Reason:    "unsupported_as_path_segment",
		Error:     errors.New("route has AS_SET(65510) as segment 2 of 2"),
		Details:   map[string]int{"State": 2},
	}
	got, err := json.Marshal(withError)
	if err != nil {
		t.Fatalf("Marshal() error: %v", err)
	}
	want := `{"Validator":"aspa","State":"invalid","Reason":"unsupported_as_path_segment","Error":"route has AS_SET(65510) as segment 2 of 2","Details":{"State":2}}`
	if string(got) != want {
		t.Fatalf("Marshal() = %s, want %s", got, want)
	}

	withoutError := ValidationOutcome{Validator: "rpki", State: "valid", Reason: "matching_roa", Details: "198.51.100.0/24"}
	got, err = json.Marshal(withoutError)
	if err != nil {
		t.Fatalf("Marshal() error: %v", err)
	}
	want = `{"Validator":"rpki","State":"valid","Reason":"matching_roa","Error":null,"Details":"198.51.100.0/24"}`
	if string(got) != want {
		t.Fatalf("Marshal() without error = %s, want %s", got, want)
	}
}

func TestValidationEventJSONCarriesOutcomeErrors(t *testing.T) {
	event := ValidationEvent{Outcome: []*ValidationOutcome{
		{Validator: "rpki", State: "valid"},
		{Validator: "aspa", State: "invalid", Error: errors.New("boom")},
	}}
	got, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("Marshal() error: %v", err)
	}
	var decoded struct {
		Outcome []struct{ Error *string }
	}
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("Unmarshal() error: %v", err)
	}
	if decoded.Outcome[0].Error != nil || decoded.Outcome[1].Error == nil || *decoded.Outcome[1].Error != "boom" {
		t.Fatalf("outcome errors = %+v, want [nil, \"boom\"]", decoded.Outcome)
	}
}

func TestValidationOutcomeJSONRoundTrip(t *testing.T) {
	in := ValidationOutcome{Validator: "aspa", State: "invalid", Reason: "r", Error: errors.New("boom")}
	data, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal() error: %v", err)
	}
	var out ValidationOutcome
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("Unmarshal() error: %v", err)
	}
	if out.Validator != in.Validator || out.State != in.State || out.Reason != in.Reason || out.Error == nil || out.Error.Error() != "boom" {
		t.Fatalf("round trip = %+v, want %+v", out, in)
	}
}
