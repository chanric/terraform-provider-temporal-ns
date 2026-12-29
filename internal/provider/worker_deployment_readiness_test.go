package provider

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hashicorp/terraform-plugin-framework/types"
	deploymentpb "go.temporal.io/api/deployment/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
)

type registrationClient struct {
	workflowservice.WorkflowServiceClient
	calls           int
	registeredAfter int
	err             error
}

func (c *registrationClient) DescribeWorkerDeploymentVersion(_ context.Context, req *workflowservice.DescribeWorkerDeploymentVersionRequest, _ ...grpc.CallOption) (*workflowservice.DescribeWorkerDeploymentVersionResponse, error) {
	c.calls++
	version := req.GetDeploymentVersion()
	if req.GetNamespace() != "test" || version.GetDeploymentName() != "payments" || version.GetBuildId() != "v2" {
		return nil, errors.New("unexpected version")
	}
	info := &deploymentpb.WorkerDeploymentVersionInfo{}
	if c.calls > c.registeredAfter {
		info.TaskQueueInfos = []*deploymentpb.WorkerDeploymentVersionInfo_VersionTaskQueueInfo{{Name: "billing"}}
	}
	return &workflowservice.DescribeWorkerDeploymentVersionResponse{WorkerDeploymentVersionInfo: info}, c.err
}

func TestWaitForTaskQueues(t *testing.T) {
	version := workerDeploymentVersionModel{DeploymentName: types.StringValue("payments"), BuildID: types.StringValue("v2")}
	t.Run("registered after startup", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client := &registrationClient{registeredAfter: 2}
			resource := workerDeploymentVersionResource{workflowServiceConnection{namespace: "test", workflowService: client}}
			if err := resource.waitForTaskQueues(t.Context(), version); err != nil || client.calls != 3 {
				t.Fatalf("got %v after %d attempts", err, client.calls)
			}
		})
	})
	t.Run("registration timeout", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client := &registrationClient{registeredAfter: 1000}
			resource := workerDeploymentVersionResource{workflowServiceConnection{namespace: "test", workflowService: client}}
			start := time.Now()
			err := resource.waitForTaskQueues(t.Context(), version)
			if err == nil || !strings.Contains(err.Error(), "payments:v2") || time.Since(start) != 5*time.Minute {
				t.Fatalf("got %v after %s", err, time.Since(start))
			}
		})
	})
	t.Run("permission denied", func(t *testing.T) {
		client := &registrationClient{err: errors.New("permission denied")}
		resource := workerDeploymentVersionResource{workflowServiceConnection{namespace: "test", workflowService: client}}
		if err := resource.waitForTaskQueues(t.Context(), version); !errors.Is(err, client.err) || client.calls != 1 {
			t.Fatalf("got %v after %d attempts", err, client.calls)
		}
	})
	t.Run("cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		client := &registrationClient{registeredAfter: 10}
		resource := workerDeploymentVersionResource{workflowServiceConnection{namespace: "test", workflowService: client}}
		if err := resource.waitForTaskQueues(ctx, version); !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want cancellation", err)
		}
	})
}
