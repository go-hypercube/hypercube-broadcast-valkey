package valkey

import (
	"context"
	"errors"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	sdk "github.com/valkey-io/valkey-go"
)

// operationError prints no native response, endpoint, credential or channel.
type operationError struct {
	operation string  // operation is fixed implementation text.
	causes    []error // causes preserve errors.Is/As without unsafe formatting.
}

func (e *operationError) Error() string   { return "broadcast valkey: " + e.operation + " failed" }
func (e *operationError) Unwrap() []error { return e.causes }

// safe retains diagnostic identity behind fixed printable text.
func safe(operation string, causes ...error) error {
	retained := make([]error, 0, len(causes))
	for _, cause := range causes {
		if cause != nil {
			retained = append(retained, cause)
		}
	}
	return &operationError{operation: operation, causes: retained}
}

// classify distinguishes definitive Redis rejection from interrupted submission.
func classify(operation string, err error, submitted bool, ctx context.Context) error {
	var native *sdk.ValkeyError
	if errors.As(err, &native) {
		return safe(operation, broadcast.ErrRejected, err)
	}
	if submitted {
		return safe(operation, broadcast.ErrSubmissionUncertain, broadcast.ErrUnavailable, err, ctx.Err())
	}
	return safe(operation, broadcast.ErrUnavailable, err, ctx.Err())
}
