package commontypes

import (
	"errors"
)

var (
	ErrMessagePrefixEmpty        = errors.New("empty prefix")
	ErrMessageBaseAttrsEmpty     = errors.New("empty base attributes")
	ErrMessageInvalidPeerIP      = errors.New("invalid peer IP")
	ErrMessageInvalidBMPSourceIP = errors.New("invalid BMP source IP")
	ErrMessageInvalidRouteAction = errors.New("invalid route action")
)
