package provider

import (
	"context"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/types"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
)

type promotionClient struct {
	workflowservice.WorkflowServiceClient
	errs           []error
	conflictTokens []string
}

func (c *promotionClient) DescribeWorkerDeployment(context.Context, *workflowservice.DescribeWorkerDeploymentRequest, ...grpc.CallOption) (*workflowservice.DescribeWorkerDeploymentResponse, error) {
	token := []byte{byte('a' + len(c.conflictTokens))}
	return &workflowservice.DescribeWorkerDeploymentResponse{ConflictToken: token}, nil
}

func (c *promotionClient) SetWorkerDeploymentCurrentVersion(_ context.Context, request *workflowservice.SetWorkerDeploymentCurrentVersionRequest, _ ...grpc.CallOption) (*workflowservice.SetWorkerDeploymentCurrentVersionResponse, error) {
	c.conflictTokens = append(c.conflictTokens, string(request.GetConflictToken()))
	err := c.errs[len(c.conflictTokens)-1]
	return &workflowservice.SetWorkerDeploymentCurrentVersionResponse{}, err
}

func TestApplyCurrentVersion(t *testing.T) {
	missingTaskQueues := serviceerror.NewFailedPrecondition("proposed current version 'worker:build-2' is missing active task queues from the current version; these would become unversioned if it is set as the current version")
	noPollers := serviceerror.NewFailedPrecondition("version has no pollers")

	for _, testCase := range []struct {
		name      string
		errs      []error
		wantErr   error
		wantCalls string
	}{
		{name: "waits for the new version's Workers to poll", errs: []error{missingTaskQueues, nil}, wantCalls: "ab"},
		{name: "returns other errors at once", errs: []error{noPollers}, wantErr: noPollers, wantCalls: "a"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			client := &promotionClient{errs: testCase.errs}
			current := &workerDeploymentCurrentResource{workerDeploymentConnection{workflowService: client}}
			err := current.applyCurrentVersion(context.Background(), workerDeploymentCurrentModel{
				DeploymentName: types.StringValue("worker"), BuildID: types.StringValue("build-2"),
			})
			if err != testCase.wantErr {
				t.Errorf("got err %v, want %v", err, testCase.wantErr)
			}
			// Each attempt must use a fresh conflict token, since a new Worker changes the Deployment.
			calls := ""
			for _, token := range client.conflictTokens {
				calls += token
			}
			if calls != testCase.wantCalls {
				t.Errorf("got conflict tokens %q, want %q", calls, testCase.wantCalls)
			}
		})
	}
}
