package aspa

import (
	"errors"
)

var (
	ASPAErrValidatorNotInitialized = errors.New("validator not initialized")
	ASPAErrSnapshotUnavailable     = errors.New("snapshot unavailable")
	ASPAErrInvalidConfig           = errors.New("invalid config")
	ASPAErrInvalidASPath           = errors.New("invalid AS path")
	ASPAErrUnsupportedAFI          = errors.New("unsupported AFI")
	ASPAErrRoleRequired            = errors.New("role required")
	ASPAErrInvalidSourceType       = errors.New("invalid source type")
	ASPAErrInvalidSourceFormat     = errors.New("invalid source format")
	ASPAErrInvalidSourceURL        = errors.New("invalid source URL")
)
