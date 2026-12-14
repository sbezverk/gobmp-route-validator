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

type ASPathSegmentType uint8

const (
	ASSet            ASPathSegmentType = 1 // unordered set
	ASSequence       ASPathSegmentType = 2 // ordered sequence
	ASConfedSequence ASPathSegmentType = 3
	ASConfedSet      ASPathSegmentType = 4
)

func (v *RPKIRouteValidator) effectiveOriginAS(route *commontypes.RouteToInspect) (uint32, rpki.OriginASState) {
	if len(route.ASPath) > 0 && len(route.ASPath) < len(route.ASPathSegments) {
		return route.ASPath[len(route.ASPath)-1], rpki.OriginASValid
	}

	for i := len(route.ASPathSegments) - 1; i >= 0; i-- {
		seg := route.ASPathSegments[i]
		switch ASPathSegmentType(seg.Type) {
		case ASConfedSequence, ASConfedSet:
			return 0, rpki.OriginASUnknown

		case ASSequence:
			if len(seg.ASNs) > 0 {
				return seg.ASNs[len(seg.ASNs)-1], rpki.OriginASValid
			}

		case ASSet:
			if len(seg.ASNs) > 0 {
				return 0, rpki.OriginASNone // Passing sentinel value for AS set, which will be interpreted by RPKI as Origin NONE
			}

		default:
			return 0, rpki.OriginASInvalid
		}
	}
	return 0, rpki.OriginASInvalid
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
	if state == rpki.OriginASInvalid || state == rpki.OriginASNone || state == rpki.OriginASUnknown {
		originAS = route.OriginAS
	}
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
	result, err := v.Validator.Validate(&aspa.Route{
		Prefix:         route.Prefix,
		PrefixLen:      route.PrefixLen,
		RouterIP:       route.RouterIP,
		PeerIP:         route.PeerIP,
		PeerASN:        route.PeerASN,
		IsIPv4:         route.IsIPv4,
		ASPath:         route.ASPath,
		ASPathSegments: route.ASPathSegments,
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
