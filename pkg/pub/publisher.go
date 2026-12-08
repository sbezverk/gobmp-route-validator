package pub

import (
	"context"

	commontypes "github.com/sbezverk/gobmp-route-validator/pkg/common_types"
)

type Publisher interface {
	Enqueue(ctx context.Context, event *commontypes.ValidationEvent, onDelivery func(error)) error
	Start() error
	Stop()
}
