package provider

import (
	"context"
	"errors"
	"testing"
)

func TestRetryComputeAccessDenied(t *testing.T) {
	accessDenied := errors.New("default: failed to invoke lambda: api error AccessDeniedException")

	t.Run("retries until AWS allows access", func(t *testing.T) {
		calls := 0
		err := retryComputeAccessDenied(context.Background(), lambdaProviderType, func() error {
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
		err := retryComputeAccessDenied(context.Background(), lambdaProviderType, func() error {
			calls++
			return invalid
		})
		if !errors.Is(err, invalid) || calls != 1 {
			t.Fatalf("got err %v after %d calls, want %v after 1", err, calls, invalid)
		}
	})

	t.Run("retries Cloud Run permission denials", func(t *testing.T) {
		calls := 0
		denied := errors.New("default: worker pool not found: rpc error: code = PermissionDenied desc = Permission 'run.workerpools.get' denied")
		err := retryComputeAccessDenied(context.Background(), cloudRunProviderType, func() error {
			calls++
			if calls == 1 {
				return denied
			}
			return nil
		})
		if err != nil || calls != 2 {
			t.Fatalf("got err %v after %d calls, want nil after 2", err, calls)
		}
	})

	t.Run("returns other Cloud Run errors at once", func(t *testing.T) {
		calls := 0
		notFound := errors.New("default: worker pool not found: rpc error: code = NotFound desc = Resource 'temporal-worker' was not found")
		err := retryComputeAccessDenied(context.Background(), cloudRunProviderType, func() error {
			calls++
			return notFound
		})
		if !errors.Is(err, notFound) || calls != 1 {
			t.Fatalf("got err %v after %d calls, want %v after 1", err, calls, notFound)
		}
	})

	t.Run("stops when the context ends", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := retryComputeAccessDenied(ctx, lambdaProviderType, func() error { return accessDenied })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got err %v, want %v", err, context.Canceled)
		}
	})
}
