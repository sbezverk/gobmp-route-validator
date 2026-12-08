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
	result, err := v.Validator.Validate(&rpki.Route{
		Prefix:    route.Prefix,
		PrefixLen: route.PrefixLen,
		OriginAS:  route.OriginAS,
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
		PeerIP:         route.PeerIP,
		PeerASN:        route.PeerASN,
		IsIPv4:         route.IsIPv4,
		ASPath:         route.ASPath,
		ASPathSegments: route.ASPathSegments,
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
