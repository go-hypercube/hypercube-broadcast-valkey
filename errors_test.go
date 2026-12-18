package valkey

import (
	"errors"
	"strings"
	"testing"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// diagnosticCause models a typed private backend diagnostic.
type diagnosticCause struct{}

func (*diagnosticCause) Error() string { return "private-credential private-topic" }
func TestSafeErrorsKeepCausesWithoutNilUnwrapEntries(t *testing.T) {
	cause := &diagnosticCause{}
	err := safe("publish", broadcast.ErrUnavailable, nil, errors.Join(broadcast.ErrSubmissionUncertain, cause))
	if strings.Contains(err.Error(), "private") {
		t.Fatal("raw diagnostic leaked")
	}
	if !errors.Is(err, broadcast.ErrSubmissionUncertain) {
		t.Fatal("lost classification")
	}
	var typed *diagnosticCause
	if !errors.As(err, &typed) || typed != cause {
		t.Fatal("lost typed cause")
	}
	for _, item := range err.(interface{ Unwrap() []error }).Unwrap() {
		if item == nil {
			t.Fatal("invalid nil cause in multi-Unwrap")
		}
	}
}
