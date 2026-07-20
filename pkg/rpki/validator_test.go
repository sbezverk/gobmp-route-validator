package rpki

import (
	"errors"
	"io"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewValidatorLoadsFileAndBuildsBuckets(t *testing.T) {
	validator := newTestValidator(t, "validator_roas.json")

	if validator.snapshot.Load() == nil || validator.snapshot.Load().table == nil {
		t.Fatal("currentTable is nil")
	}

	tests := []struct {
		name      string
		prefix    string
		wantASN   uint32
		wantMax   int
		wantFound bool
	}{
		{
			name:      "deduplicates by keeping largest max length",
			prefix:    "10.0.0.0/8",
			wantASN:   65000,
			wantMax:   24,
			wantFound: true,
		},
		{
			name:      "keeps second ASN on same prefix",
			prefix:    "10.0.0.0/8",
			wantASN:   65001,
			wantMax:   16,
			wantFound: true,
		},
		{
			name:      "keeps more-specific prefix separate",
			prefix:    "10.0.1.0/24",
			wantASN:   65002,
			wantMax:   24,
			wantFound: true,
		},
		{
			name:      "masks non-canonical prefix before insert",
			prefix:    "192.0.2.0/24",
			wantASN:   65003,
			wantMax:   24,
			wantFound: true,
		},
		{
			name:      "loads IPv6 prefix",
			prefix:    "2001:db8::/32",
			wantASN:   65010,
			wantMax:   48,
			wantFound: true,
		},
		{
			name:      "does not invent absent prefix",
			prefix:    "10.0.2.0/24",
			wantASN:   65002,
			wantFound: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bucket, ok := validator.snapshot.Load().table.Get(mustPrefix(t, tt.prefix))
			if ok != tt.wantFound {
				t.Fatalf("Get(%s) found=%v, want %v", tt.prefix, ok, tt.wantFound)
			}
			if !tt.wantFound {
				return
			}

			gotMax, ok := bucket.byASN[tt.wantASN]
			if !ok {
				t.Fatalf("bucket for %s missing ASN %d", tt.prefix, tt.wantASN)
			}
			if gotMax != tt.wantMax {
				t.Fatalf("bucket for %s ASN %d maxLength=%d, want %d", tt.prefix, tt.wantASN, gotMax, tt.wantMax)
			}
		})
	}
}

func TestValidatorStatsSnapshotReflectsCurrentState(t *testing.T) {
	validator := newTestValidator(t, "validator_roas.json")

	if _, err := validator.Validate(&Route{
		Prefix:    "10.0.0.0",
		PrefixLen: 8,
		OriginAS:  65000,
	}); err != nil {
		t.Fatalf("Validate(valid) error=%v", err)
	}
	if _, err := validator.Validate(&Route{
		Prefix:    "10.0.7.0",
		PrefixLen: 24,
		OriginAS:  65100,
	}); err != nil {
		t.Fatalf("Validate(invalid) error=%v", err)
	}

	stats := validator.GetStatsSnapshot()
	if stats.RPKISnapshotVRPsTotal != 6 {
		t.Fatalf("snapshot VRPs total=%d, want 6", stats.RPKISnapshotVRPsTotal)
	}
	if stats.RPKISnapshotIPv4VRPsTotal != 5 {
		t.Fatalf("snapshot IPv4 VRPs total=%d, want 5", stats.RPKISnapshotIPv4VRPsTotal)
	}
	if stats.RPKISnapshotIPv6VRPsTotal != 1 {
		t.Fatalf("snapshot IPv6 VRPs total=%d, want 1", stats.RPKISnapshotIPv6VRPsTotal)
	}
	if stats.RPKIValidateTotal != 2 {
		t.Fatalf("validate total=%d, want 2", stats.RPKIValidateTotal)
	}
	if stats.RPKIValidateInvalidTotal != 1 {
		t.Fatalf("validate invalid total=%d, want 1", stats.RPKIValidateInvalidTotal)
	}
	if stats.RPKISnapshotSwapsTotal != 1 {
		t.Fatalf("snapshot swaps total=%d, want 1", stats.RPKISnapshotSwapsTotal)
	}
	if _, err := validator.GetStatsJson(); err != nil {
		t.Fatalf("GetStatsJson() error=%v", err)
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

func TestNewValidatorRejectsBadConfig(t *testing.T) {
	tests := []struct {
		name            string
		cfg             *ValidatorConfig
		wantErr         error
		wantAnyErr      bool
		wantUnavailable bool
	}{
		{
			name:       "nil config",
			cfg:        nil,
			wantAnyErr: true,
		},
		{
			name: "unsupported source",
			cfg: &ValidatorConfig{
				SourceType:   "http",
				SourceFormat: "json",
			},
			wantErr: RPKIErrInvalidSourceType,
		},
		{
			name: "unsupported format",
			cfg: &ValidatorConfig{
				SourceType:   "file",
				SourceFormat: "xml",
				VRPFile:      fixturePath(t, "validator_roas.json"),
			},
			wantErr: RPKIErrInvalidSourceFormat,
		},
		{
			name: "url source without urls",
			cfg: &ValidatorConfig{
				SourceType:       "url",
				SourceFormat:     "json",
				MaxResponseBytes: 1 << 20,
			},
			wantErr: RPKIErrInvalidSourceType,
		},
		{
			name: "url source rejects http",
			cfg: &ValidatorConfig{
				SourceType:       "url",
				SourceFormat:     "json",
				VRPURL:           []string{"http://example.com/vrps.json"},
				MaxResponseBytes: 1 << 20,
			},
			wantErr: RPKIErrInvalidSourceURL,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			validator, err := NewValidator(tt.cfg, nil)
			if tt.wantUnavailable {
				if err != nil {
					t.Fatalf("NewValidator() error=%v, want nil", err)
				}
				assertUnavailableValidator(t, validator)
				return
			}
			if tt.wantAnyErr {
				if err == nil {
					t.Fatal("NewValidator() succeeded, want error")
				}
				return
			}
			if err == nil {
				t.Fatal("NewValidator() succeeded, want error")
			}
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("NewValidator() error=%v, want errors.Is(..., %v)", err, tt.wantErr)
			}
		})
	}
}

func TestNewValidatorReturnsUnavailableForInvalidROAs(t *testing.T) {
	tests := []struct {
		name string
		json string
	}{
		{
			name: "max length shorter than prefix length",
			json: `{
  "metadata": {"generated": 1784192685, "generatedTime": "2026-07-16T09:04:45Z"},
  "roas": [{"asn": "AS65000", "prefix": "10.0.0.0/8", "maxLength": 7, "ta": "test"}]
}`,
		},
		{
			name: "IPv4 max length too long",
			json: `{
  "metadata": {"generated": 1784192685, "generatedTime": "2026-07-16T09:04:45Z"},
  "roas": [{"asn": "AS65000", "prefix": "10.0.0.0/8", "maxLength": 33, "ta": "test"}]
}`,
		},
		{
			name: "invalid ASN",
			json: `{
  "metadata": {"generated": 1784192685, "generatedTime": "2026-07-16T09:04:45Z"},
  "roas": [{"asn": "65000", "prefix": "10.0.0.0/8", "maxLength": 24, "ta": "test"}]
}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			file := writeTempVRPJSON(t, tt.json)
			validator, err := NewValidator(&ValidatorConfig{
				SourceType:   "file",
				SourceFormat: "json",
				VRPFile:      file,
			}, nil)
			if err != nil {
				t.Fatalf("NewValidator() error=%v, want nil", err)
			}
			assertUnavailableValidator(t, validator)
		})
	}
}

func TestNewValidatorAllowsASZeroROA(t *testing.T) {
	file := writeTempVRPJSON(t, `{
  "metadata": {"generated": 1784192685, "generatedTime": "2026-07-16T09:04:45Z"},
  "roas": [
    {"asn": "AS0", "prefix": "203.0.113.0/24", "maxLength": 24, "ta": "test"},
    {"asn": "AS0", "prefix": "198.51.100.0/24", "maxLength": 24, "ta": "test"},
    {"asn": "AS65000", "prefix": "198.51.100.0/24", "maxLength": 24, "ta": "test"}
  ]
}`)
	validator, err := NewValidator(&ValidatorConfig{
		SourceType:   "file",
		SourceFormat: "json",
		VRPFile:      file,
	}, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}

	tests := []struct {
		name       string
		route      Route
		wantState  ValidationState
		wantReason string
	}{
		{
			name: "AS0-only covering ROA makes route invalid",
			route: Route{
				Prefix:    "203.0.113.0",
				PrefixLen: 24,
				OriginAS:  65000,
			},
			wantState:  Invalid,
			wantReason: ValidationReasonOriginASMismatch,
		},
		{
			name: "matching nonzero ROA remains valid",
			route: Route{
				Prefix:    "198.51.100.0",
				PrefixLen: 24,
				OriginAS:  65000,
			},
			wantState:  Valid,
			wantReason: ValidationReasonMatchingROA,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := validator.Validate(&tt.route)
			if err != nil {
				t.Fatalf("Validate() error=%v", err)
			}
			if got.State != tt.wantState {
				t.Fatalf("Validate() state=%v, want %v", got.State, tt.wantState)
			}
			if got.Reason != tt.wantReason {
				t.Fatalf("Validate() reason=%q, want %q", got.Reason, tt.wantReason)
			}
		})
	}
}

func TestNewValidatorLoadsURLAndPromotesCacheFile(t *testing.T) {
	body := testVRPJSON("AS65000", "10.0.0.0/8", 24)
	vrpURL := "https://rpki.test/vrps.json"
	setTestVRPHTTPClient(t, newTestVRPHTTPClient(http.StatusOK, body))

	vrpFile := filepath.Join(t.TempDir(), "vrps.cache.json")
	cfg := &ValidatorConfig{
		SourceType:       "url",
		SourceFormat:     "json",
		VRPFile:          vrpFile,
		VRPURL:           []string{vrpURL},
		FetchTimeout:     time.Second,
		MaxResponseBytes: 1 << 20,
		StaleAfter:       time.Hour,
		ExpireAfter:      time.Hour,
		RequireInitial:   true,
	}

	validator, err := NewValidator(cfg, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}
	if validator.snapshotSrc != vrpURL {
		t.Fatalf("snapshotSrc=%q, want %q", validator.snapshotSrc, vrpURL)
	}
	if validator.getSnapshotStatus() != SnapshotFresh {
		t.Fatalf("snapshot status=%v, want %v", validator.getSnapshotStatus(), SnapshotFresh)
	}
	if _, err := os.Stat(vrpFile); err != nil {
		t.Fatalf("promoted VRP file stat error=%v", err)
	}
	if _, err := os.Stat(cfg.cacheFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cache file stat error=%v, want not exist", err)
	}

	got, err := validator.Validate(&Route{
		Prefix:    "10.0.0.0",
		PrefixLen: 8,
		OriginAS:  65000,
	})
	if err != nil {
		t.Fatalf("Validate() error=%v", err)
	}
	if got.State != Valid {
		t.Fatalf("Validate() state=%v, want %v", got.State, Valid)
	}

	promoted, err := loadVRPTableFromFile(vrpFile)
	if err != nil {
		t.Fatalf("loadVRPTableFromFile(%q) error=%v", vrpFile, err)
	}
	if len(promoted.ROAs) != 1 || promoted.ROAs[0].ASN != "AS65000" {
		t.Fatalf("promoted ROAs=%+v, want AS65000", promoted.ROAs)
	}
}

func TestNewValidatorFallsBackToStaleFileWhenURLDownloadFails(t *testing.T) {
	vrpURL := "https://rpki.test/vrps.json"
	setTestVRPHTTPClient(t, newTestVRPHTTPClient(http.StatusServiceUnavailable, "temporarily unavailable"))

	vrpFile := writeTempVRPJSON(t, testVRPJSON("AS65050", "10.0.0.0/8", 24))
	cfg := &ValidatorConfig{
		SourceType:       "url",
		SourceFormat:     "json",
		VRPFile:          vrpFile,
		VRPURL:           []string{vrpURL},
		FetchTimeout:     time.Second,
		MaxResponseBytes: 1 << 20,
		StaleAfter:       time.Hour,
		ExpireAfter:      time.Hour,
		RequireInitial:   true,
	}

	validator, err := NewValidator(cfg, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}
	if validator.getSnapshotStatus() != SnapshotStale {
		t.Fatalf("snapshot status=%v, want %v", validator.getSnapshotStatus(), SnapshotStale)
	}

	got, err := validator.Validate(&Route{
		Prefix:    "10.0.0.0",
		PrefixLen: 8,
		OriginAS:  65050,
	})
	if err != nil {
		t.Fatalf("Validate() error=%v", err)
	}
	if got.State != Valid {
		t.Fatalf("Validate() state=%v, want %v", got.State, Valid)
	}
}

func TestNewValidatorRejectsExpiredFallbackFileByGeneratedTime(t *testing.T) {
	vrpURL := "https://rpki.test/vrps.json"
	setTestVRPHTTPClient(t, newTestVRPHTTPClient(http.StatusServiceUnavailable, "temporarily unavailable"))

	vrpFile := writeTempVRPJSON(t, testVRPJSONGeneratedAt(time.Now().Add(-2*time.Hour), "AS65050", "10.0.0.0/8", 24))
	validator, err := NewValidator(&ValidatorConfig{
		SourceType:       "url",
		SourceFormat:     "json",
		VRPFile:          vrpFile,
		VRPURL:           []string{vrpURL},
		FetchTimeout:     time.Second,
		MaxResponseBytes: 1 << 20,
		StaleAfter:       time.Hour,
		ExpireAfter:      time.Hour,
		RequireInitial:   false,
	}, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}
	assertUnavailableValidator(t, validator)
}

func TestNewValidatorReturnsUnavailableWhenURLAndFallbackAreUnavailable(t *testing.T) {
	vrpURL := "https://rpki.test/vrps.json"
	setTestVRPHTTPClient(t, newTestVRPHTTPClient(http.StatusServiceUnavailable, "temporarily unavailable"))

	validator, err := NewValidator(&ValidatorConfig{
		SourceType:       "url",
		SourceFormat:     "json",
		VRPFile:          filepath.Join(t.TempDir(), "missing-vrps.json"),
		VRPURL:           []string{vrpURL},
		FetchTimeout:     time.Second,
		MaxResponseBytes: 1 << 20,
		StaleAfter:       time.Hour,
		ExpireAfter:      time.Hour,
		RequireInitial:   false,
	}, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}
	assertUnavailableValidator(t, validator)
}

func TestValidateScaffold(t *testing.T) {
	validator := newTestValidator(t, "validator_roas.json")

	tests := []struct {
		name       string
		route      Route
		wantState  ValidationState
		wantReason string
	}{
		{
			name: "valid exact prefix",
			route: Route{
				Prefix:    "10.0.0.0",
				PrefixLen: 8,
				OriginAS:  65000,
			},
			wantState:  Valid,
			wantReason: ValidationReasonMatchingROA,
		},
		{
			name: "valid more-specific within maxLength",
			route: Route{
				Prefix:    "10.0.7.0",
				PrefixLen: 24,
				OriginAS:  65000,
			},
			wantState:  Valid,
			wantReason: ValidationReasonMatchingROA,
		},
		{
			name: "unauthorized origin ASN",
			route: Route{
				Prefix:    "10.0.7.0",
				PrefixLen: 24,
				OriginAS:  65100,
			},
			wantState:  Invalid,
			wantReason: ValidationReasonOriginASMismatch,
		},
		{
			name: "prefix length exceeds maxLength",
			route: Route{
				Prefix:    "10.0.7.0",
				PrefixLen: 24,
				OriginAS:  65001,
			},
			wantState:  Invalid,
			wantReason: ValidationReasonPrefixLengthExceeded,
		},
		{
			name: "not found",
			route: Route{
				Prefix:    "198.51.100.0",
				PrefixLen: 24,
				OriginAS:  65000,
			},
			wantState:  NotFound,
			wantReason: ValidationReasonNoCoveringROA,
		},
		{
			name: "valid IPv6",
			route: Route{
				Prefix:    "2001:db8:1::",
				PrefixLen: 48,
				OriginAS:  65010,
			},
			wantState:  Valid,
			wantReason: ValidationReasonMatchingROA,
		},
		{
			name: "valid non-canonical route prefix",
			route: Route{
				Prefix:    "10.0.7.9",
				PrefixLen: 24,
				OriginAS:  65000,
			},
			wantState:  Valid,
			wantReason: ValidationReasonMatchingROA,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			got, err := validator.Validate(&tt.route)
			if err != nil {
				t.Fatalf("Validate() error=%v", err)
			}
			if got.State != tt.wantState {
				t.Fatalf("Validate() state=%v, want %v", got.State, tt.wantState)
			}
			if got.Reason != tt.wantReason {
				t.Fatalf("Validate() reason=%q, want %q", got.Reason, tt.wantReason)
			}
			if got.RoutePrefix.IsValid() && got.RoutePrefix != got.RoutePrefix.Masked() {
				t.Fatalf("Validate() returned non-canonical route prefix %s", got.RoutePrefix)
			}
		})
	}
}

func TestValidateRejectsInvalidInput(t *testing.T) {
	validator := newTestValidator(t, "validator_roas.json")

	tests := []struct {
		name       string
		validator  *Validator
		route      *Route
		wantState  ValidationState
		wantReason string
		wantErr    error
	}{
		{
			name:       "nil route",
			validator:  validator,
			route:      nil,
			wantState:  Invalid,
			wantReason: ValidationReasonInvalidRoute,
			wantErr:    RPKIErrInvalidRouteObject,
		},
		{
			name:      "invalid route prefix",
			validator: validator,
			route: &Route{
				Prefix:    "not-a-prefix",
				PrefixLen: 24,
				OriginAS:  65000,
			},
			wantState:  Invalid,
			wantReason: ValidationReasonInvalidRoute,
			wantErr:    RPKIErrInvalidRouteObject,
		},
		{
			name:      "origin AS zero",
			validator: validator,
			route: &Route{
				Prefix:    "10.0.0.0",
				PrefixLen: 8,
				OriginAS:  0,
			},
			wantState:  Invalid,
			wantReason: ValidationReasonInvalidOriginAS,
			wantErr:    RPKIErrInvalidRouteObject,
		},
		{
			name:      "nil validator",
			validator: nil,
			route: &Route{
				Prefix:    "10.0.0.0",
				PrefixLen: 8,
				OriginAS:  65000,
			},
			wantState:  Unavailable,
			wantReason: ValidationReasonValidatorNotInitialized,
			wantErr:    RPKIErrValidatorNotInitialized,
		},
		{
			name:      "validator without loaded table",
			validator: &Validator{},
			route: &Route{
				Prefix:    "10.0.0.0",
				PrefixLen: 8,
				OriginAS:  65000,
			},
			wantState:  Unavailable,
			wantReason: ValidationReasonSnapshotUnavailable,
			wantErr:    RPKIErrValidatorNotInitialized,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.validator.Validate(tt.route)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Validate() error=%v, want errors.Is(..., %v)", err, tt.wantErr)
			}
			if got.State != tt.wantState {
				t.Fatalf("Validate() state=%v, want %v", got.State, tt.wantState)
			}
			if got.Reason != tt.wantReason {
				t.Fatalf("Validate() reason=%q, want %q", got.Reason, tt.wantReason)
			}
		})
	}
}

func newTestValidator(t *testing.T, fixture string) *Validator {
	t.Helper()

	validator, err := NewValidator(&ValidatorConfig{
		SourceType:   "file",
		SourceFormat: "json",
		VRPFile:      fixturePath(t, fixture),
	}, nil)
	if err != nil {
		t.Fatalf("NewValidator() error=%v", err)
	}

	return validator
}

func assertUnavailableValidator(t *testing.T, validator *Validator) {
	t.Helper()

	if validator == nil {
		t.Fatal("validator is nil")
	}
	if validator.snapshot.Load() != nil && validator.snapshot.Load().table != nil {
		t.Fatal("currentTable is not nil")
	}

	got, err := validator.Validate(&Route{
		Prefix:    "10.0.0.0",
		PrefixLen: 8,
		OriginAS:  65000,
	})
	if !errors.Is(err, RPKIErrValidatorNotInitialized) {
		t.Fatalf("Validate() error=%v, want errors.Is(..., %v)", err, RPKIErrValidatorNotInitialized)
	}
	if got.State != Unavailable {
		t.Fatalf("Validate() state=%v, want %v", got.State, Unavailable)
	}
	if got.Reason != ValidationReasonSnapshotUnavailable {
		t.Fatalf("Validate() reason=%q, want %q", got.Reason, ValidationReasonSnapshotUnavailable)
	}
}

func fixturePath(t *testing.T, name string) string {
	t.Helper()

	candidates := []string{
		filepath.Join("testdata", name),
		filepath.Join("pkg", "rpki", "testdata", name),
	}

	for _, candidate := range candidates {
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}

	t.Fatalf("fixture %q not found in candidates %v", name, candidates)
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

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newTestVRPHTTPClient(statusCode int, body string) *http.Client {
	return &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode:    statusCode,
				Status:        http.StatusText(statusCode),
				Header:        make(http.Header),
				Body:          io.NopCloser(strings.NewReader(body)),
				ContentLength: int64(len(body)),
				Request:       req,
			}, nil
		}),
	}
}

func setTestVRPHTTPClient(t *testing.T, client *http.Client) {
	t.Helper()

	previous := newVRPHTTPClient
	newVRPHTTPClient = func(timeout time.Duration) *http.Client {
		copied := *client
		copied.Timeout = timeout
		return &copied
	}
	t.Cleanup(func() {
		newVRPHTTPClient = previous
	})
}
