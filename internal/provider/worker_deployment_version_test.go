package provider

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/attr"
	"github.com/hashicorp/terraform-plugin-framework/types"
	computepb "go.temporal.io/api/compute/v1"
	"go.temporal.io/sdk/converter"
)

func TestRetryComputeAccessDenied(t *testing.T) {
	accessDenied := errors.New("default: failed to invoke lambda: api error AccessDeniedException")

	t.Run("retries until AWS allows access", func(t *testing.T) {
		var requestIDs []string
		err := retryComputeAccessDenied(context.Background(), lambdaProviderType, func(requestID string) error {
			requestIDs = append(requestIDs, requestID)
			if len(requestIDs) == 1 {
				return accessDenied
			}
			return nil
		})
		if err != nil || len(requestIDs) != 2 || requestIDs[0] == requestIDs[1] {
			t.Fatalf("got err %v with request IDs %v, want success after 2 distinct IDs", err, requestIDs)
		}
	})

	t.Run("returns other errors at once", func(t *testing.T) {
		calls := 0
		invalid := errors.New("invalid scaling group")
		err := retryComputeAccessDenied(context.Background(), lambdaProviderType, func(string) error {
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
		err := retryComputeAccessDenied(context.Background(), cloudRunProviderType, func(string) error {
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
		err := retryComputeAccessDenied(context.Background(), cloudRunProviderType, func(string) error {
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
		err := retryComputeAccessDenied(ctx, lambdaProviderType, func(string) error { return accessDenied })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got err %v, want %v", err, context.Canceled)
		}
	})
}

func TestScalingGroupUpdateMaskPaths(t *testing.T) {
	const lambdaARN = "arn:aws:lambda:us-west-2:123456789012:function:worker"
	const endpointARN = "arn:aws:bedrock-agentcore:us-west-2:123456789012:runtime/assistant-a1b2c3d4e5/runtime-endpoint/"
	group := func(providerType, arnKey, arn, scalerType string, scaler any) *computepb.ComputeConfigScalingGroup {
		t.Helper()
		details, err := converter.GetDefaultDataConverter().ToPayload(map[string]string{
			arnKey: arn, "role": "arn:aws:iam::123456789012:role/invocation", "role_external_id": "id",
		})
		if err != nil {
			t.Fatal(err)
		}
		result := &computepb.ComputeConfigScalingGroup{
			Provider: &computepb.ComputeProvider{Type: providerType, Details: details},
			Scaler:   &computepb.ComputeScaler{Type: scalerType},
		}
		if scaler != nil {
			if result.Scaler.Details, err = converter.GetDefaultDataConverter().ToPayload(scaler); err != nil {
				t.Fatal(err)
			}
		}
		return result
	}
	lambda := func(arn string) *computepb.ComputeConfigScalingGroup {
		return group(lambdaProviderType, "arn", arn, noSyncScalerType, nil)
	}
	agentCore := func(endpoint, scalerType string, scaler any) *computepb.ComputeConfigScalingGroup {
		return group(agentCoreProviderType, "endpoint_arn", endpointARN+endpoint, scalerType, scaler)
	}
	cooloff := map[string]any{"scale_up_cooloff_ms": 500}
	allPaths := []string{"provider.type", "provider.details", "scaler.type", "scaler.details"}
	for _, testCase := range []struct {
		name             string
		desired, current *computepb.ComputeConfigScalingGroup
		want             []string
	}{
		{"unchanged", agentCore("one", "no-sync", cooloff), agentCore("one", "no-sync", cooloff), nil},
		{"repairs an unqualified Lambda ARN", lambda(lambdaARN + ":2"), lambda(lambdaARN), []string{"provider.details"}},
		{"changes the endpoint", agentCore("two", "no-sync", nil), agentCore("one", "no-sync", nil), []string{"provider.details"}},
		{"sets zero", agentCore("one", "no-sync", map[string]any{"scale_up_cooloff_ms": 0}), agentCore("one", "no-sync", nil), []string{"scaler.details"}},
		{"treats an integer string as equal", agentCore("one", "no-sync", cooloff), agentCore("one", "no-sync", map[string]any{"scale_up_cooloff_ms": "500"}), nil},
		{"keeps an omitted scaler", agentCore("one", "no-sync", nil), agentCore("one", "", nil), nil},
		{"configures an omitted scaler", agentCore("one", "no-sync", cooloff), agentCore("one", "", nil), []string{"scaler.type", "scaler.details"}},
		{"switches provider", agentCore("one", "no-sync", nil), lambda(lambdaARN + ":2"), allPaths},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := scalingGroupUpdateMaskPaths(testCase.desired, testCase.current)
			if err != nil || !slices.Equal(got, testCase.want) {
				t.Fatalf("got %v, err %v, want %v", got, err, testCase.want)
			}
		})
	}
}

func TestValidateAWSScalingGroup(t *testing.T) {
	const endpointARN = "arn:aws:bedrock-agentcore:us-west-2:123456789012:runtime/assistant-a1b2c3d4e5/runtime-endpoint/one"
	const roleARN = "arn:aws:iam::123456789012:role/invocation"
	for _, testCase := range []struct {
		name               string
		endpoint, role, id types.String
		cooloff            types.Int64
		wantErrors         int
	}{
		{"valid", types.StringValue(endpointARN), types.StringValue(roleARN), types.StringValue("id"), types.Int64Value(0), 0},
		{"unknown until apply", types.StringUnknown(), types.StringUnknown(), types.StringUnknown(), types.Int64Unknown(), 0},
		{"invalid", types.StringValue("runtime"), types.StringValue("role"), types.StringValue(""), types.Int64Value(-1), 4},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			group := types.ObjectValueMust(map[string]attr.Type{
				"endpoint_arn": types.StringType, "invocation_role_arn": types.StringType, "external_id": types.StringType, "scale_up_cooloff_ms": types.Int64Type,
			}, map[string]attr.Value{
				"endpoint_arn": testCase.endpoint, "invocation_role_arn": testCase.role, "external_id": testCase.id, "scale_up_cooloff_ms": testCase.cooloff,
			})
			if got := validateAWSScalingGroup("agent_core", group); got.ErrorsCount() != testCase.wantErrors {
				t.Fatalf("got %d errors, want %d: %v", got.ErrorsCount(), testCase.wantErrors, got)
			}
		})
	}
}
