package validator

import (
	"context"

	"github.com/sbezverk/gobmp-route-validator/pkg/aspa"
	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
	"github.com/sbezverk/gobmp-route-validator/pkg/rpki"
)

type RouteValidator interface {
	Name() string
	Validate(ctx context.Context, route *commontypes.RouteToInspect) ValidationOutcome
}

type RPKIRouteValidator struct {
	Validator *rpki.Validator
}

func (v *RPKIRouteValidator) Name() string {
	return "rpki"
}

func (v *RPKIRouteValidator) Validate(ctx context.Context, route *commontypes.RouteToInspect) ValidationOutcome {
	if v == nil || v.Validator == nil {
		return ValidationOutcome{
			Validator: "rpki",
			State:     "error",
			Reason:    "validator is nil",
		}
	}
	if route == nil {
		return ValidationOutcome{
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

func (v *ASPARouteValidator) Validate(ctx context.Context, route *commontypes.RouteToInspect) ValidationOutcome {
	if v == nil || v.Validator == nil {
		return ValidationOutcome{
			Validator: "aspa",
			State:     "error",
			Reason:    "validator is nil",
		}
	}
	if route == nil {
		return ValidationOutcome{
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

type ValidationOutcome struct {
	Validator string
	State     string                       // valid, invalid, not_found, unavailable, error
	Reason    commontypes.ValidationReason // invalid_asn, invalid_length, aspa_provider_invalid, etc.
	Error     error
	Details   any // optional typed/detail payload
}

func mapRPKIResult(result rpki.ValidationResult, err error) ValidationOutcome {
	outcome := ValidationOutcome{
		Validator: "rpki",
		State:     result.State.String(),
		Reason:    result.Reason,
		Error:     err,
		Details:   result.RoutePrefix,
	}
	return outcome
}

func mapASPAResult(result aspa.ValidationResult, err error) ValidationOutcome {
	outcome := ValidationOutcome{
		Validator: "aspa",
		State:     result.State.String(),
		Reason:    result.Reason,
		Error:     err,
		Details:   result,
	}
	return outcome
}
