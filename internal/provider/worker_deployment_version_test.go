package provider

import (
	"context"
	"errors"
	"testing"
)

func TestRetryLambdaAccessDenied(t *testing.T) {
	accessDenied := errors.New("default: failed to invoke lambda: api error AccessDeniedException")

	t.Run("retries until AWS allows access", func(t *testing.T) {
		calls := 0
		err := retryLambdaAccessDenied(context.Background(), func() error {
			calls++
			if calls == 1 {
				return accessDenied
			}
			return nil
		})
		if err != nil || calls != 2 {
			t.Fatalf("got err %v after %d calls, want success after 2", err, calls)
		}
	})

	t.Run("returns other errors at once", func(t *testing.T) {
		calls := 0
		invalid := errors.New("invalid scaling group")
		err := retryLambdaAccessDenied(context.Background(), func() error {
			calls++
			return invalid
		})
		if !errors.Is(err, invalid) || calls != 1 {
			t.Fatalf("got err %v after %d calls, want %v after 1", err, calls, invalid)
		}
	})

	t.Run("stops when the context ends", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := retryLambdaAccessDenied(ctx, func() error { return accessDenied })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got err %v, want %v", err, context.Canceled)
		}
	})
}
