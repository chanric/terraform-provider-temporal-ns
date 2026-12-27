package provider

import (
	"context"
	"time"
)

// retryTransient repeats a call while it returns a transient error. When time runs out, it returns that error rather
// than the resulting context error.
func retryTransient(ctx context.Context, timeout, interval time.Duration, isTransient func(error) bool, call func(context.Context) error) error {
	deadline, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var transientErr error
	for {
		err := call(deadline)
		if err != nil && deadline.Err() != nil && transientErr != nil {
			return transientErr
		}
		if err == nil || !isTransient(err) {
			return err
		}
		transientErr = err
		select {
		case <-deadline.Done():
			return err
		case <-time.After(interval):
		}
	}
}
