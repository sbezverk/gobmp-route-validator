package rpki

import "errors"

var (
	// ErrInvalidSourceType is returned when the source type is not supported
	RPKIErrInvalidSourceType       = errors.New("rpki: Invalid source type")
	RPKIErrInvalidSourceFormat     = errors.New("rpki: Invalid source format")
	RPKIErrInvalidRouteObject      = errors.New("rpki: Invalid route object")
	RPKIErrValidatorNotInitialized = errors.New("rpki: Validator is not initialized")
	RPKIErrInvalidSourceURL        = errors.New("rpki: Invalid source URL")
	RPKIErrSnapshotUnavailable     = errors.New("rpki: Snapshot unavailable")
)
