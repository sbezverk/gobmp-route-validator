package validator

import (
	"context"

	"github.com/sbezverk/gobmp-route-validator/pkg/aspa"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp-route-validator/pkg/rpki"
)

type RouteValidator interface {
	Name() string
	Validate(ctx context.Context, route *commontypes.RouteToInspect) commontypes.ValidationOutcome
}

type RPKIRouteValidator struct {
	Validator *rpki.Validator
}

func (v *RPKIRouteValidator) Name() string {
	return "rpki"
}

// effectiveOriginAS derives the route origin from the effective AS path (RFC 6811). For an empty
// path or a final confederation segment, it uses the local speaker ASN when available.
func (v *RPKIRouteValidator) effectiveOriginAS(route *commontypes.RouteToInspect) (uint32, rpki.OriginASState) {
	path, flags, err := commontypes.BuildEffectivePath(route)
	if err != nil {
		return 0, rpki.OriginASInvalid
	}
	if len(path) == 0 {
		if route.LocalASN != 0 {
			return route.LocalASN, rpki.OriginASValid
		}
		return 0, rpki.OriginASUnknown
	}
	asn, kind := path.Origin()
	switch kind {
	case commontypes.OriginASN:
		if asn == commontypes.ASTrans && flags.Has(commontypes.PathUnresolvedASTrans) {
			return 0, rpki.OriginASUnknown
		}
		return asn, rpki.OriginASValid
	case commontypes.OriginASSet:
		return 0, rpki.OriginASNone // Interpreted by RPKI as Origin NONE
	case commontypes.OriginASConfed:
		if route.LocalASN != 0 {
			return route.LocalASN, rpki.OriginASValid
		}
		return 0, rpki.OriginASUnknown
	default:
		return 0, rpki.OriginASUnknown
	}
}

func (v *RPKIRouteValidator) Validate(ctx context.Context, route *commontypes.RouteToInspect) commontypes.ValidationOutcome {
	if v == nil || v.Validator == nil {
		return commontypes.ValidationOutcome{
			Validator: "rpki",
			State:     "error",
			Reason:    "validator is nil",
		}
	}
	if route == nil {
		return commontypes.ValidationOutcome{
			Validator: "rpki",
			State:     "error",
			Reason:    "route is nil",
		}
	}
	originAS, state := v.effectiveOriginAS(route)
	result, err := v.Validator.Validate(&rpki.Route{
		Prefix:        route.Prefix,
		PrefixLen:     route.PrefixLen,
		OriginAS:      originAS,
		OriginASState: state,
	})

	return mapRPKIResult(result, err)
}

type ASPARouteValidator struct {
	Validator *aspa.Validator
}

func (v *ASPARouteValidator) Name() string {
	return "aspa"
}

func (v *ASPARouteValidator) Validate(ctx context.Context, route *commontypes.RouteToInspect) commontypes.ValidationOutcome {
	if v == nil || v.Validator == nil {
		return commontypes.ValidationOutcome{
			Validator: "aspa",
			State:     "error",
			Reason:    "validator is nil",
		}
	}
	if route == nil {
		return commontypes.ValidationOutcome{
			Validator: "aspa",
			State:     "error",
			Reason:    "route is nil",
		}
	}
	path, flags, pathErr := commontypes.BuildEffectivePath(route)
	result, err := v.Validator.Validate(&aspa.Route{
		Prefix:         route.Prefix,
		PrefixLen:      route.PrefixLen,
		RouterIP:       route.RouterIP,
		PeerIP:         route.PeerIP,
		PeerASN:        route.PeerASN,
		IsIPv4:         route.IsIPv4,
		ASPath:         path,
		PathFlags:      flags,
		PathError:      pathErr,
		LocalRouteRole: route.LocalRouteRole,
		PeerRouteRole:  route.PeerRouteRole,
	})

	return mapASPAResult(result, err)
}

func mapRPKIResult(result rpki.ValidationResult, err error) commontypes.ValidationOutcome {
	outcome := commontypes.ValidationOutcome{
		Validator: "rpki",
		State:     result.State.String(),
		Reason:    result.Reason,
		Error:     err,
		Details:   result.RoutePrefix,
	}
	return outcome
}

func mapASPAResult(result aspa.ValidationResult, err error) commontypes.ValidationOutcome {
	outcome := commontypes.ValidationOutcome{
		Validator: "aspa",
		State:     result.State.String(),
		Reason:    result.Reason,
		Error:     err,
		Details:   result,
	}
	return outcome
}

type Handler func(ctx context.Context, event *commontypes.InspectionEnvelope, complete func(error), metadata map[string]any) error
