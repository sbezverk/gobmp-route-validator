package aspa

import (
	"fmt"
	"net/netip"
	"os"
	"strconv"
	"strings"

	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp/pkg/bgp"
	yaml "go.yaml.in/yaml/v3"
)

// peers:
//   - router_ip: 10.0.0.1
//     peer_ip: 192.0.2.10
//     peer_asn: 65010
//     local_route_role: provider
//     peer_route_role: customer

type RouteRolesConfig struct {
	Entries []RouteRoleEntry `yaml:"peers"`
}

func (c *RouteRolesConfig) Validate() error {
	for i, entry := range c.Entries {
		if err := entry.Validate(); err != nil {
			return fmt.Errorf("invalid entry at index %d: %v", i, err)
		}
	}
	return nil
}

type RouteRoleEntry struct {
	RouterIP       string `yaml:"router_ip"`
	PeerIP         string `yaml:"peer_ip"`
	PeerASN        uint32 `yaml:"peer_asn"`
	LocalRouteRole string `yaml:"local_route_role"`
	PeerRouteRole  string `yaml:"peer_route_role"`
}

func (e *RouteRoleEntry) Validate() error {
	if e.RouterIP == "" {
		return fmt.Errorf("router IP is required")
	}
	if _, err := netip.ParseAddr(e.RouterIP); err != nil {
		return fmt.Errorf("invalid router IP: %v", err)
	}
	if e.PeerIP == "" {
		return fmt.Errorf("peer IP is required")
	}
	if _, err := netip.ParseAddr(e.PeerIP); err != nil {
		return fmt.Errorf("invalid peer IP: %v", err)
	}
	if e.PeerASN == 0 {
		return fmt.Errorf("peer ASN is required")
	}
	if e.LocalRouteRole == "" {
		return fmt.Errorf("local route role is required")
	}
	if err := CheckRouteRole(e.LocalRouteRole); err != nil {
		return fmt.Errorf("invalid local route role: %v", err)
	}
	if e.PeerRouteRole == "" {
		return fmt.Errorf("peer route role is required")
	}
	if err := CheckRouteRole(e.PeerRouteRole); err != nil {
		return fmt.Errorf("invalid peer route role: %v", err)
	}
	if err := CheckRoleCompatibility(e.LocalRouteRole, e.PeerRouteRole); err != nil {
		return fmt.Errorf("incompatible route roles: %v", err)
	}

	return nil
}

func LoadRouteRolesConfigFromYaml(file string) (*RouteRolesConfig, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var cfg RouteRolesConfig
	decoder := yaml.NewDecoder(strings.NewReader(string(data)))
	decoder.KnownFields(true)
	if err := decoder.Decode(&cfg); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &cfg, nil
}

func CheckRouteRole(role string) error {
	// An empty role indicates that no role was supplied.
	if role == "" {
		return nil
	}
	validRoles := []string{"customer", "provider", "peer", "routeserver", "routeserverclient"}
	for _, r := range validRoles {
		if strings.TrimSpace(strings.ToLower(role)) == r {
			return nil
		}
	}
	return fmt.Errorf("invalid route role %q", role)
}

func CheckRoleCompatibility(localRole, peerRole string) error {
	if localRole == "" && peerRole == "" {
		return nil
	}
	if err := CheckRouteRole(localRole); err != nil {
		return fmt.Errorf("invalid local route role: %v", err)
	}
	if err := CheckRouteRole(peerRole); err != nil {
		return fmt.Errorf("invalid peer route role: %v", err)
	}
	switch strings.TrimSpace(strings.ToLower(localRole)) {
	case "customer":
		if strings.TrimSpace(strings.ToLower(peerRole)) != "provider" {
			return fmt.Errorf("customer local role must have provider peer role")
		}
	case "provider":
		if strings.TrimSpace(strings.ToLower(peerRole)) != "customer" {
			return fmt.Errorf("provider local role must have customer peer role")
		}
	case "peer":
		if strings.TrimSpace(strings.ToLower(peerRole)) != "peer" {
			return fmt.Errorf("peer local role must have peer peer role")
		}
	case "routeserver":
		if strings.TrimSpace(strings.ToLower(peerRole)) != "routeserverclient" {
			return fmt.Errorf("routeserver local role must have routeserverclient peer role")
		}
	case "routeserverclient":
		if strings.TrimSpace(strings.ToLower(peerRole)) != "routeserver" {
			return fmt.Errorf("routeserverclient local role must have routeserver peer role")
		}
	}

	return nil
}

func MakeRouteRoleReferenceKey(local, peer string, asn uint32) (string, error) {
	local = strings.TrimSpace(strings.ToLower(local))
	peer = strings.TrimSpace(strings.ToLower(peer))
	if local == "" || peer == "" {
		return "", fmt.Errorf("local and peer must be non-empty")
	}
	la, err := netip.ParseAddr(local)
	if err != nil {
		return "", fmt.Errorf("invalid local address: %v", err)
	}
	ra, err := netip.ParseAddr(peer)
	if err != nil {
		return "", fmt.Errorf("invalid peer address: %v", err)
	}

	return la.String() + "|" + ra.String() + "|" + strconv.FormatUint(uint64(asn), 10), nil
}

type RouteRoleReference interface {
	GetEffectiveRouteRole(key string) (*RouteRolesTuple, error)
}

type RouteRolesTuple struct {
	LocalRole *bgp.BGPRole
	PeerRole  *bgp.BGPRole
}

func (r RouteRolesTuple) String() string {
	localRole := "nil"
	peerRole := "nil"
	if r.LocalRole != nil {
		localRole = r.LocalRole.String()
	}
	if r.PeerRole != nil {
		peerRole = r.PeerRole.String()
	}
	return fmt.Sprintf("LocalRole: %s, PeerRole: %s", localRole, peerRole)
}

func RouteRoleFromString(role string) (*bgp.BGPRole, error) {
	if err := CheckRouteRole(role); err != nil {
		return nil, err
	}
	var r bgp.BGPRole
	switch strings.TrimSpace(strings.ToLower(role)) {
	case "customer":
		r = bgp.BGPRoleCustomer
		return &r, nil
	case "provider":
		r = bgp.BGPRoleProvider
		return &r, nil
	case "peer":
		r = bgp.BGPRolePeer
		return &r, nil
	case "routeserver":
		r = bgp.BGPRoleRS
		return &r, nil
	case "routeserverclient":
		r = bgp.BGPRoleRSClient
		return &r, nil
	default:
		return nil, fmt.Errorf("unknown route role: %s", role)
	}
}

var _ RouteRoleReference = &routeRoleReference{}

type routeRoleReference struct {
	// Entries are keyd by a combination of router and peer address in the format "local|peer"
	entries  map[string]RouteRolesTuple
	fallback RouteRolesTuple
}

func (r *routeRoleReference) GetEffectiveRouteRole(key string) (*RouteRolesTuple, error) {
	if val, ok := r.entries[key]; ok {
		return &val, nil
	}
	if r.fallback.LocalRole != nil && r.fallback.PeerRole != nil {
		return &r.fallback, nil
	}
	return nil, commontypes.ErrRouteRoleReferenceNotFound
}

func NewRouteRoleReference(cfg *RouteRolesConfig, localRouteRole, peerRouteRole string) (RouteRoleReference, error) {
	if localRouteRole == "" != (peerRouteRole == "") {
		return nil, fmt.Errorf("either both local and peer route roles must be specified or neither")
	}
	reference := &routeRoleReference{
		entries:  make(map[string]RouteRolesTuple),
		fallback: RouteRolesTuple{},
	}
	if cfg != nil {
		for _, entry := range cfg.Entries {
			key, err := MakeRouteRoleReferenceKey(entry.RouterIP, entry.PeerIP, entry.PeerASN)
			if err != nil {
				return nil, err
			}
			lr, err := RouteRoleFromString(entry.LocalRouteRole)
			if err != nil {
				return nil, err
			}
			pr, err := RouteRoleFromString(entry.PeerRouteRole)
			if err != nil {
				return nil, err
			}
			tuple := RouteRolesTuple{
				LocalRole: lr,
				PeerRole:  pr,
			}
			if ref, ok := reference.entries[key]; !ok {
				reference.entries[key] = tuple
			} else {
				// Ignoring duplicate entries with the same key and same route roles, other conflicts are reported
				if ref.LocalRole != nil && tuple.LocalRole != nil && *ref.LocalRole != *tuple.LocalRole {
					return nil, fmt.Errorf("conflicting local route role for key %s", key)
				}
				if ref.PeerRole != nil && tuple.PeerRole != nil && *ref.PeerRole != *tuple.PeerRole {
					return nil, fmt.Errorf("conflicting peer route role for key %s", key)
				}
			}
		}
	}
	reference.fallback = RouteRolesTuple{
		LocalRole: nil,
		PeerRole:  nil,
	}
	localRouteRole = strings.TrimSpace(strings.ToLower(localRouteRole))
	if localRouteRole != "" {
		lr, err := RouteRoleFromString(localRouteRole)
		if err != nil {
			return nil, err
		}
		reference.fallback.LocalRole = lr
	}
	peerRouteRole = strings.TrimSpace(strings.ToLower(peerRouteRole))
	if peerRouteRole != "" {
		pr, err := RouteRoleFromString(peerRouteRole)
		if err != nil {
			return nil, err
		}
		reference.fallback.PeerRole = pr
	}

	return reference, nil
}
