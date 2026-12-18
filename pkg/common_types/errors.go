package commontypes

import (
	"errors"
)

var (
	ErrMessagePrefixEmpty        = errors.New("empty prefix")
	ErrMessageBaseAttrsEmpty     = errors.New("empty base attributes")
	ErrMessageInvalidPeerIP      = errors.New("invalid peer IP")
	ErrMessageInvalidBMPSourceIP = errors.New("invalid BMP source IP")
	ErrMessageInvalidRouterIP    = errors.New("invalid router IP")
	ErrMessageInvalidRouteAction = errors.New("invalid route action")

	ErrRouteRoleReferenceNotFound = errors.New("route role reference not found")

	ErrRouteNil                 = errors.New("route is nil")
	ErrASPathInvalidSegmentType = errors.New("invalid AS path segment type")
	ErrASPathZeroASN            = errors.New("AS path contains ASN 0")
	ErrASPathNotSequence        = errors.New("AS path contains a non AS_SEQUENCE segment")
)
