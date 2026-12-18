package rpki

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/netip"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp-route-validator/pkg/snapshot"
)

func TestDecodeBuildsVRPStore(t *testing.T) {
	f, err := os.Open(fixturePath(t, "validator_roas.json"))
	if err != nil {
		t.Fatalf("Open() error=%v", err)
	}
	defer f.Close()

	v := &Validator{}
	store, metadata, err := v.Decode(context.Background(), f)
	if err != nil {
		t.Fatalf("Decode() error=%v", err)
	}
	if err := v.Check(context.Background(), store); err != nil {
		t.Fatalf("Check() error=%v", err)
	}
	if metadata.EntriesCount != 6 {
		t.Fatalf("metadata entries=%d, want 6", metadata.EntriesCount)
	}
	if metadata.GeneratedAt.IsZero() {
		t.Fatal("metadata generated time is zero")
	}
	if store.VRPCount != 6 || store.IPv4VRPCount != 5 || store.IPv6VRPCount != 1 {
		t.Fatalf("store counts=(%d,%d,%d), want (6,5,1)", store.VRPCount, store.IPv4VRPCount, store.IPv6VRPCount)
	}

	tests := []struct {
		name      string
		prefix    string
		asn       uint32
		wantMax   int
		wantFound bool
	}{
		{name: "largest duplicate max length", prefix: "10.0.0.0/8", asn: 65000, wantMax: 24, wantFound: true},
		{name: "second ASN on same prefix", prefix: "10.0.0.0/8", asn: 65001, wantMax: 16, wantFound: true},
		{name: "more-specific prefix", prefix: "10.0.1.0/24", asn: 65002, wantMax: 24, wantFound: true},
		{name: "masked source prefix", prefix: "192.0.2.0/24", asn: 65003, wantMax: 24, wantFound: true},
		{name: "IPv6 prefix", prefix: "2001:db8::/32", asn: 65010, wantMax: 48, wantFound: true},
		{name: "absent prefix", prefix: "10.0.2.0/24", asn: 65002, wantFound: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bucket, ok := store.bartTable.Get(mustPrefix(t, tt.prefix))
			if ok != tt.wantFound {
				t.Fatalf("Get(%s) found=%t, want %t", tt.prefix, ok, tt.wantFound)
			}
			if !tt.wantFound {
				return
			}
			if got := bucket.byASN[tt.asn]; got != tt.wantMax {
				t.Fatalf("prefix %s ASN %d maxLength=%d, want %d", tt.prefix, tt.asn, got, tt.wantMax)
			}
		})
	}
}

func TestDecodeRejectsInvalidVRPTables(t *testing.T) {
	tests := []struct {
		name    string
		payload string
	}{
		{name: "malformed JSON", payload: "{"},
		{name: "trailing JSON", payload: validVRPJSON("AS65000", "10.0.0.0/8", 24) + `{}`},
		{name: "missing generated timestamp", payload: `{"metadata":{"generatedTime":"2026-07-16T09:04:45Z"},"roas":[{"asn":"AS65000","prefix":"10.0.0.0/8","maxLength":24,"ta":"test"}]}`},
		{name: "missing generated time", payload: `{"metadata":{"generated":1784192685},"roas":[{"asn":"AS65000","prefix":"10.0.0.0/8","maxLength":24,"ta":"test"}]}`},
		{name: "invalid generated time", payload: `{"metadata":{"generated":1784192685,"generatedTime":"bad"},"roas":[{"asn":"AS65000","prefix":"10.0.0.0/8","maxLength":24,"ta":"test"}]}`},
		{name: "no ROAs", payload: validVRPTableJSON(nil)},
		{name: "missing ASN", payload: validVRPTableJSON([]ROA{{Prefix: "10.0.0.0/8", MaxLength: 24, TA: "test"}})},
		{name: "ASN without AS prefix", payload: validVRPTableJSON([]ROA{{ASN: "65000", Prefix: "10.0.0.0/8", MaxLength: 24, TA: "test"}})},
		{name: "ASN outside uint32", payload: validVRPTableJSON([]ROA{{ASN: "AS4294967296", Prefix: "10.0.0.0/8", MaxLength: 24, TA: "test"}})},
		{name: "invalid prefix", payload: validVRPTableJSON([]ROA{{ASN: "AS65000", Prefix: "bad", MaxLength: 24, TA: "test"}})},
		{name: "missing max length", payload: validVRPTableJSON([]ROA{{ASN: "AS65000", Prefix: "10.0.0.0/8", TA: "test"}})},
		{name: "IPv4 max length too large", payload: validVRPTableJSON([]ROA{{ASN: "AS65000", Prefix: "10.0.0.0/8", MaxLength: 33, TA: "test"}})},
		{name: "IPv6 max length too large", payload: validVRPTableJSON([]ROA{{ASN: "AS65000", Prefix: "2001:db8::/32", MaxLength: 129, TA: "test"}})},
		{name: "max length shorter than prefix", payload: validVRPTableJSON([]ROA{{ASN: "AS65000", Prefix: "10.0.0.0/8", MaxLength: 7, TA: "test"}})},
		{name: "missing trust anchor", payload: validVRPTableJSON([]ROA{{ASN: "AS65000", Prefix: "10.0.0.0/8", MaxLength: 24}})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, _, err := (&Validator{}).Decode(context.Background(), bytes.NewBufferString(tt.payload))
			if err == nil {
				t.Fatalf("Decode() store=%+v, want error", store)
			}
			if store != nil {
				t.Fatalf("Decode() store=%+v, want nil on error", store)
			}
		})
	}
}

func TestCheckRejectsInvalidStore(t *testing.T) {
	v := &Validator{}
	if err := v.Check(context.Background(), nil); err == nil {
		t.Fatal("Check(nil) succeeded, want error")
	}
	if err := v.Check(context.Background(), &Store{}); err == nil {
		t.Fatal("Check(empty store) succeeded, want error")
	}
}

func TestNewValidatorRejectsBadConfig(t *testing.T) {
	tests := []struct {
		name       string
		cfg        *ValidatorConfig
		wantErr    error
		wantAnyErr bool
	}{
		{name: "nil config", wantAnyErr: true},
		{
			name: "unsupported source",
			cfg: &ValidatorConfig{SnapshotConfig: snapshot.SourceConfig{
				SourceType: "http", SourceFormat: "json",
			}},
			wantErr: snapshot.SnapshotErrInvalidSourceType,
		},
		{
			name: "unsupported format",
			cfg: &ValidatorConfig{SnapshotConfig: snapshot.SourceConfig{
				SourceType: "file", SourceFormat: "xml", SourceFile: fixturePath(t, "validator_roas.json"),
			}},
			wantErr: snapshot.SnapshotErrInvalidSourceFormat,
		},
		{
			name: "URL source without URLs",
			cfg: &ValidatorConfig{SnapshotConfig: snapshot.SourceConfig{
				SourceType: "url", SourceFormat: "json",
			}},
			wantErr: snapshot.SnapshotErrInvalidSourceType,
		},
		{
			name: "URL source rejects HTTP",
			cfg: &ValidatorConfig{SnapshotConfig: snapshot.SourceConfig{
				SourceType: "url", SourceFormat: "json", SourceURLs: []string{"http://example.com/vrps.json"},
			}},
			wantErr: snapshot.SnapshotErrInvalidSourceURL,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			validator, err := NewValidator(context.Background(), tt.cfg, nil)
			if err == nil {
				t.Fatalf("NewValidator() validator=%+v, want error", validator)
			}
			if !tt.wantAnyErr && !errors.Is(err, tt.wantErr) {
				t.Fatalf("NewValidator() error=%v, want errors.Is(..., %v)", err, tt.wantErr)
			}
		})
	}
}

func TestNewValidatorUsesStableSnapshotName(t *testing.T) {
	file := writeTempVRPJSON(t, validVRPJSON("AS65000", "10.0.0.0/8", 24))
	cfg := testValidatorConfig(file, time.Hour, 24*time.Hour)
	cfg.SnapshotConfig.Name = ""
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	v, err := NewValidator(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}
	waitForSnapshotState(t, v, snapshot.SnapshotFresh)
	if got := v.GetStatsSnapshot().SnapshotStats.SnapshotName; got != v.Name() {
		t.Fatalf("snapshot name=%q, want %q", got, v.Name())
	}
}

func TestValidate(t *testing.T) {
	v := newTestValidator(t, "validator_roas.json")
	tests := []struct {
		name       string
		route      Route
		wantState  ValidationState
		wantReason string
	}{
		{name: "valid exact prefix", route: Route{Prefix: "10.0.0.0", PrefixLen: 8, OriginAS: 65000}, wantState: ValidState, wantReason: string(ValidationReasonMatchingROA)},
		{name: "valid more-specific", route: Route{Prefix: "10.0.7.0", PrefixLen: 24, OriginAS: 65000}, wantState: ValidState, wantReason: string(ValidationReasonMatchingROA)},
		{name: "unauthorized origin", route: Route{Prefix: "10.0.7.0", PrefixLen: 24, OriginAS: 65100}, wantState: InvalidState, wantReason: string(ValidationReasonOriginASMismatch)},
		{name: "prefix length exceeded", route: Route{Prefix: "10.0.7.0", PrefixLen: 24, OriginAS: 65001}, wantState: InvalidState, wantReason: string(ValidationReasonPrefixLengthExceeded)},
		{name: "not found", route: Route{Prefix: "198.51.100.0", PrefixLen: 24, OriginAS: 65000}, wantState: NotFoundState, wantReason: string(ValidationReasonNoCoveringROA)},
		{name: "valid IPv6", route: Route{Prefix: "2001:db8:1::", PrefixLen: 48, OriginAS: 65010}, wantState: ValidState, wantReason: string(ValidationReasonMatchingROA)},
		{name: "non-canonical route", route: Route{Prefix: "10.0.7.9", PrefixLen: 24, OriginAS: 65000}, wantState: ValidState, wantReason: string(ValidationReasonMatchingROA)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := v.Validate(&tt.route)
			if err != nil {
				t.Fatalf("Validate() error=%v", err)
			}
			if got.State != tt.wantState || string(got.Reason) != tt.wantReason {
				t.Fatalf("Validate()=(%s,%q), want (%s,%q)", got.State, got.Reason, tt.wantState, tt.wantReason)
			}
			if got.SnapshotState != snapshot.SnapshotFresh {
				t.Fatalf("snapshot state=%s, want fresh", got.SnapshotState)
			}
			if got.RoutePrefix.IsValid() && got.RoutePrefix != got.RoutePrefix.Masked() {
				t.Fatalf("returned non-canonical prefix %s", got.RoutePrefix)
			}
		})
	}
}

func TestValidateOriginASStates(t *testing.T) {
	v := newTestValidator(t, "validator_roas.json")
	tests := []struct {
		name             string
		route            Route
		wantState        ValidationState
		wantReason       commontypes.ValidationReason
		wantRouteOrigin  uint32
		checkRouteOrigin bool
	}{
		{
			name: "none does not match preserved display ASN",
			route: Route{
				Prefix: "10.0.0.0", PrefixLen: 8, OriginAS: 65000,
				OriginASState: OriginASNone,
			},
			wantState: InvalidState, wantReason: ValidationReasonOriginASNone,
			wantRouteOrigin: 65000, checkRouteOrigin: true,
		},
		{
			name: "none without covering ROA is not found",
			route: Route{
				Prefix: "198.51.100.0", PrefixLen: 24, OriginAS: 65000,
				OriginASState: OriginASNone,
			},
			wantState: NotFoundState, wantReason: ValidationReasonNoCoveringROA,
			wantRouteOrigin: 65000, checkRouteOrigin: true,
		},
		{
			name: "none with zero display ASN still checks coverage",
			route: Route{
				Prefix: "10.0.0.0", PrefixLen: 8,
				OriginASState: OriginASNone,
			},
			wantState: InvalidState, wantReason: ValidationReasonOriginASNone,
			wantRouteOrigin: 0, checkRouteOrigin: true,
		},
		{
			name: "unknown with zero display ASN remains unknown",
			route: Route{
				Prefix: "10.0.0.0", PrefixLen: 8,
				OriginASState: OriginASUnknown,
			},
			wantState: UnknownState, wantReason: ValidationReasonOriginASUnknown,
		},
		{
			name: "invalid state does not match preserved display ASN",
			route: Route{
				Prefix: "10.0.0.0", PrefixLen: 8, OriginAS: 65000,
				OriginASState: OriginASInvalid,
			},
			wantState: InvalidState, wantReason: ValidationReasonOriginASMismatch,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := v.Validate(&tt.route)
			if err != nil {
				t.Fatalf("Validate() error=%v", err)
			}
			if got.State != tt.wantState || got.Reason != tt.wantReason {
				t.Fatalf("Validate()=(%s,%q), want (%s,%q)", got.State, got.Reason, tt.wantState, tt.wantReason)
			}
			if tt.checkRouteOrigin && got.RouteOriginAS != tt.wantRouteOrigin {
				t.Fatalf("RouteOriginAS=%d, want %d", got.RouteOriginAS, tt.wantRouteOrigin)
			}
		})
	}
}

func TestValidateAllowsASZeroVRP(t *testing.T) {
	file := writeTempVRPJSON(t, validVRPTableJSON([]ROA{
		{ASN: "AS0", Prefix: "203.0.113.0/24", MaxLength: 24, TA: "test"},
		{ASN: "AS0", Prefix: "198.51.100.0/24", MaxLength: 24, TA: "test"},
		{ASN: "AS65000", Prefix: "198.51.100.0/24", MaxLength: 24, TA: "test"},
	}))
	v := newTestValidatorFromFile(t, file, time.Hour, 24*time.Hour)

	tests := []struct {
		name       string
		route      Route
		wantState  ValidationState
		wantReason string
	}{
		{name: "AS0-only covering VRP", route: Route{Prefix: "203.0.113.0", PrefixLen: 24, OriginAS: 65000}, wantState: InvalidState, wantReason: string(ValidationReasonOriginASMismatch)},
		{name: "matching nonzero VRP", route: Route{Prefix: "198.51.100.0", PrefixLen: 24, OriginAS: 65000}, wantState: ValidState, wantReason: string(ValidationReasonMatchingROA)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := v.Validate(&tt.route)
			if err != nil {
				t.Fatalf("Validate() error=%v", err)
			}
			if got.State != tt.wantState || string(got.Reason) != tt.wantReason {
				t.Fatalf("Validate()=(%s,%q), want (%s,%q)", got.State, got.Reason, tt.wantState, tt.wantReason)
			}
		})
	}
}

func TestValidateRejectsInvalidInput(t *testing.T) {
	v := newTestValidator(t, "validator_roas.json")
	tests := []struct {
		name       string
		validator  *Validator
		route      *Route
		wantState  ValidationState
		wantReason string
		wantErr    error
	}{
		{name: "nil route", validator: v, wantState: InvalidState, wantReason: string(ValidationReasonInvalidRoute), wantErr: RPKIErrInvalidRouteObject},
		{name: "invalid prefix", validator: v, route: &Route{Prefix: "bad", PrefixLen: 24, OriginAS: 65000}, wantState: InvalidState, wantReason: string(ValidationReasonInvalidRoute), wantErr: RPKIErrInvalidRouteObject},
		{name: "origin AS zero", validator: v, route: &Route{Prefix: "10.0.0.0", PrefixLen: 8}, wantState: InvalidState, wantReason: string(ValidationReasonInvalidOriginAS), wantErr: RPKIErrInvalidRouteObject},
		{name: "nil validator", route: &Route{Prefix: "10.0.0.0", PrefixLen: 8, OriginAS: 65000}, wantState: UnavailableState, wantReason: string(ValidationReasonValidatorNotInitialized), wantErr: RPKIErrValidatorNotInitialized},
		{name: "uninitialized validator", validator: &Validator{}, route: &Route{Prefix: "10.0.0.0", PrefixLen: 8, OriginAS: 65000}, wantState: UnavailableState, wantReason: string(ValidationReasonValidatorNotInitialized), wantErr: RPKIErrValidatorNotInitialized},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.validator.Validate(tt.route)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Validate() error=%v, want errors.Is(..., %v)", err, tt.wantErr)
			}
			if got.State != tt.wantState || string(got.Reason) != tt.wantReason {
				t.Fatalf("Validate()=(%s,%q), want (%s,%q)", got.State, got.Reason, tt.wantState, tt.wantReason)
			}
		})
	}
}

func TestValidateWithUnavailableSnapshot(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	v, err := NewValidator(ctx, testValidatorConfig(filepath.Join(t.TempDir(), "missing.json"), time.Hour, 24*time.Hour), nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}

	got, err := v.Validate(&Route{Prefix: "10.0.0.0", PrefixLen: 8, OriginAS: 65000})
	if err != nil {
		t.Fatalf("Validate() error=%v, want nil", err)
	}
	if got.State != UnknownState || got.Reason != ValidationReasonSnapshotUnavailable {
		t.Fatalf("Validate()=(%s,%q), want (unknown,%q)", got.State, got.Reason, ValidationReasonSnapshotUnavailable)
	}
	if got.SnapshotState != snapshot.SnapshotUnavailable {
		t.Fatalf("snapshot state=%s, want unavailable", got.SnapshotState)
	}
}

func TestValidatorStatsUseInstalledSnapshot(t *testing.T) {
	v := newTestValidator(t, "validator_roas.json")
	if _, err := v.Validate(&Route{Prefix: "10.0.0.0", PrefixLen: 8, OriginAS: 65000}); err != nil {
		t.Fatalf("Validate(valid) error=%v", err)
	}
	if _, err := v.Validate(&Route{Prefix: "10.0.7.0", PrefixLen: 24, OriginAS: 65100}); err != nil {
		t.Fatalf("Validate(invalid) error=%v", err)
	}

	stats := v.GetStatsSnapshot()
	if stats.RPKISnapshotVRPsTotal != 6 || stats.RPKISnapshotIPv4VRPsTotal != 5 || stats.RPKISnapshotIPv6VRPsTotal != 1 {
		t.Fatalf("snapshot counts=(%d,%d,%d), want (6,5,1)", stats.RPKISnapshotVRPsTotal, stats.RPKISnapshotIPv4VRPsTotal, stats.RPKISnapshotIPv6VRPsTotal)
	}
	if stats.RPKIValidateTotal != 2 || stats.RPKIValidateInvalidTotal != 1 {
		t.Fatalf("validation counts=(%d,%d), want (2,1)", stats.RPKIValidateTotal, stats.RPKIValidateInvalidTotal)
	}
	if stats.SnapshotStats.SnapshotName != "rpki-test" || stats.SnapshotStats.SnapshotState != snapshot.SnapshotFresh.String() {
		t.Fatalf("snapshot stats=(%q,%q), want (rpki-test,fresh)", stats.SnapshotStats.SnapshotName, stats.SnapshotStats.SnapshotState)
	}
	if stats.SnapshotStats.SnapshotSwapsTotal != 1 {
		t.Fatalf("snapshot swaps=%d, want 1", stats.SnapshotStats.SnapshotSwapsTotal)
	}

	raw, err := v.GetStatsJson()
	if err != nil {
		t.Fatalf("GetStatsJson() error=%v", err)
	}
	var decoded RPKIStatsSnapshot
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("Unmarshal(stats) error=%v", err)
	}
	if decoded.RPKISnapshotVRPsTotal != stats.RPKISnapshotVRPsTotal || decoded.SnapshotStats.SnapshotState != stats.SnapshotStats.SnapshotState {
		t.Fatalf("decoded stats=%+v, want %+v", decoded, stats)
	}
}

func TestUpdateMaxInt64OnlyRaisesValue(t *testing.T) {
	var value atomic.Int64
	updateMaxInt64(&value, 10)
	updateMaxInt64(&value, 3)
	updateMaxInt64(&value, 12)
	if got := value.Load(); got != 12 {
		t.Fatalf("max value=%d, want 12", got)
	}
}

func newTestValidator(t *testing.T, fixture string) *Validator {
	t.Helper()
	return newTestValidatorFromFile(t, fixturePath(t, fixture), 10*365*24*time.Hour, 20*365*24*time.Hour)
}

func newTestValidatorFromFile(t *testing.T, file string, staleAfter, expireAfter time.Duration) *Validator {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	v, err := NewValidator(ctx, testValidatorConfig(file, staleAfter, expireAfter), nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}
	waitForSnapshotState(t, v, snapshot.SnapshotFresh)
	return v
}

func testValidatorConfig(file string, staleAfter, expireAfter time.Duration) *ValidatorConfig {
	return &ValidatorConfig{SnapshotConfig: snapshot.SourceConfig{
		Name:              "rpki-test",
		SourceType:        "file",
		SourceFormat:      "json",
		SourceFile:        file,
		LoadRetryInterval: 10 * time.Millisecond,
		RefreshInterval:   time.Hour,
		StaleAfter:        staleAfter,
		ExpireAfter:       expireAfter,
		RequireInitial:    false,
	}}
}

func waitForSnapshotState(t *testing.T, v *Validator, want snapshot.SnapshotState) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var last snapshot.SnapshotState
	for time.Now().Before(deadline) {
		current, state := v.snapshotMgr.Current()
		last = state
		if state == want && (want == snapshot.SnapshotUnavailable || current != nil && current.Store != nil) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("snapshot state=%s, want %s", last, want)
}

func fixturePath(t *testing.T, name string) string {
	t.Helper()
	for _, candidate := range []string{filepath.Join("testdata", name), filepath.Join("pkg", "rpki", "testdata", name)} {
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}
	t.Fatalf("fixture %q not found", name)
	return ""
}

func mustPrefix(t *testing.T, prefix string) netip.Prefix {
	t.Helper()
	parsed, err := netip.ParsePrefix(prefix)
	if err != nil {
		t.Fatalf("ParsePrefix(%q) error=%v", prefix, err)
	}
	return parsed.Masked()
}

func writeTempVRPJSON(t *testing.T, contents string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "vrps.json")
	if err := os.WriteFile(file, []byte(contents), 0o600); err != nil {
		t.Fatalf("WriteFile() error=%v", err)
	}
	return file
}

func validVRPJSON(asn, prefix string, maxLength int) string {
	return validVRPTableJSON([]ROA{{ASN: asn, Prefix: prefix, MaxLength: maxLength, TA: "test"}})
}

func validVRPTableJSON(roas []ROA) string {
	now := time.Now().UTC()
	payload, err := json.Marshal(VRPTable{
		Metadata: Metadata{Generated: now.Unix(), GeneratedTime: now.Format(time.RFC3339Nano)},
		ROAs:     roas,
	})
	if err != nil {
		panic(err)
	}
	return string(payload)
}
