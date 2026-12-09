package consumer

type Consumer interface {
	GetErrC() <-chan error
	Stop() error
	Start() error
}
