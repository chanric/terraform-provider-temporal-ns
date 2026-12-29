package provider

import (
	"context"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/tfsdk"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/hashicorp/terraform-plugin-go/tftypes"
	deploymentpb "go.temporal.io/api/deployment/v1"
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
			current := &workerDeploymentCurrentResource{workflowServiceConnection{workflowService: client}}
			_, err := current.applyCurrentVersion(context.Background(), workerDeploymentCurrentModel{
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

// routingClient fails every ramp and can promote a version on behalf of another client.
type routingClient struct {
	workflowservice.WorkflowServiceClient
	current        string
	promoteOnFirst string
	changeOnRamp   string
	otherRamp      bool
	ramping        *deploymentpb.WorkerDeploymentVersion
	describes      int
}

func (c *routingClient) DescribeWorkerDeployment(context.Context, *workflowservice.DescribeWorkerDeploymentRequest, ...grpc.CallOption) (*workflowservice.DescribeWorkerDeploymentResponse, error) {
	c.describes++
	if c.describes == 1 && c.promoteOnFirst != "" {
		c.current = c.promoteOnFirst
	}
	return &workflowservice.DescribeWorkerDeploymentResponse{WorkerDeploymentInfo: &deploymentpb.WorkerDeploymentInfo{
		RoutingConfig: &deploymentpb.RoutingConfig{
			CurrentDeploymentVersion: &deploymentpb.WorkerDeploymentVersion{BuildId: c.current},
			RampingDeploymentVersion: c.ramping,
		},
	}}, nil
}

func (c *routingClient) SetWorkerDeploymentCurrentVersion(_ context.Context, request *workflowservice.SetWorkerDeploymentCurrentVersionRequest, _ ...grpc.CallOption) (*workflowservice.SetWorkerDeploymentCurrentVersionResponse, error) {
	c.current = request.GetBuildId()
	return &workflowservice.SetWorkerDeploymentCurrentVersionResponse{}, nil
}

func (c *routingClient) SetWorkerDeploymentRampingVersion(context.Context, *workflowservice.SetWorkerDeploymentRampingVersionRequest, ...grpc.CallOption) (*workflowservice.SetWorkerDeploymentRampingVersionResponse, error) {
	if c.changeOnRamp != "" {
		c.current = c.changeOnRamp
	}
	if c.otherRamp {
		c.ramping = &deploymentpb.WorkerDeploymentVersion{BuildId: "build-e"}
	}
	return nil, serviceerror.NewNotFound("ramp target not found")
}

func TestCreateRestoresOnlyItsOwnPromotion(t *testing.T) {
	for _, testCase := range []struct {
		name        string
		service     *routingClient
		wantCurrent string
	}{
		{name: "restores its promotion", service: &routingClient{current: "build-a"}, wantCurrent: "build-a"},
		{name: "keeps another client's promotion", service: &routingClient{current: "build-a", promoteOnFirst: "build-b"}, wantCurrent: "build-b"},
		{name: "keeps a later change", service: &routingClient{current: "build-a", changeOnRamp: "build-d"}, wantCurrent: "build-d"},
		{name: "keeps the route under a later ramp", service: &routingClient{current: "build-a", otherRamp: true}, wantCurrent: "build-b"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			current := &workerDeploymentCurrentResource{workflowServiceConnection{workflowService: testCase.service}}
			var schemaResponse resource.SchemaResponse
			current.Schema(t.Context(), resource.SchemaRequest{}, &schemaResponse)
			plan := tfsdk.Plan{Schema: schemaResponse.Schema, Raw: tftypes.NewValue(schemaResponse.Schema.Type().TerraformType(t.Context()), nil)}
			if diagnostics := plan.Set(t.Context(), &workerDeploymentCurrentModel{
				DeploymentName: types.StringValue("worker"), BuildID: types.StringValue("build-b"), AllowNoPollers: types.BoolValue(true),
				Ramping: &rampingVersionModel{BuildID: types.StringValue("build-c"), Percentage: types.Float64Value(10)},
			}); diagnostics.HasError() {
				t.Fatal(diagnostics)
			}
			response := resource.CreateResponse{State: tfsdk.State{Schema: plan.Schema, Raw: tftypes.NewValue(plan.Raw.Type(), nil)}}
			current.Create(t.Context(), resource.CreateRequest{Plan: plan}, &response)
			if !response.Diagnostics.HasError() || !response.State.Raw.IsNull() || testCase.service.current != testCase.wantCurrent {
				t.Errorf("got Current %q, state %v, diagnostics %v; want Current %q and no state",
					testCase.service.current, response.State.Raw, response.Diagnostics, testCase.wantCurrent)
			}
		})
	}
}

func TestUpdateKeepsPromotionWhenRampFails(t *testing.T) {
	service := &routingClient{current: "build-a"}
	current := &workerDeploymentCurrentResource{workflowServiceConnection{workflowService: service}}
	var schemaResponse resource.SchemaResponse
	current.Schema(t.Context(), resource.SchemaRequest{}, &schemaResponse)
	empty := tftypes.NewValue(schemaResponse.Schema.Type().TerraformType(t.Context()), nil)

	state := tfsdk.State{Schema: schemaResponse.Schema, Raw: empty}
	if diagnostics := state.Set(t.Context(), &workerDeploymentCurrentModel{
		DeploymentName: types.StringValue("worker"), BuildID: types.StringValue("build-a"), AllowNoPollers: types.BoolValue(true),
	}); diagnostics.HasError() {
		t.Fatal(diagnostics)
	}
	plan := tfsdk.Plan{Schema: schemaResponse.Schema, Raw: empty}
	if diagnostics := plan.Set(t.Context(), &workerDeploymentCurrentModel{
		DeploymentName: types.StringValue("worker"), BuildID: types.StringValue("build-b"), AllowNoPollers: types.BoolValue(true),
		Ramping: &rampingVersionModel{BuildID: types.StringValue("build-c"), Percentage: types.Float64Value(10)},
	}); diagnostics.HasError() {
		t.Fatal(diagnostics)
	}

	// Terraform starts an update response from the prior state.
	response := resource.UpdateResponse{State: state}
	current.Update(t.Context(), resource.UpdateRequest{Plan: plan, State: state}, &response)

	errs := response.Diagnostics.Errors()
	if len(errs) != 1 || errs[0].Summary() != "Set Ramping Temporal Worker Deployment Version" || errs[0].Detail() != "ramp target not found" {
		t.Errorf("got diagnostics %v, want only the ramp error", response.Diagnostics)
	}
	if service.current != "build-b" {
		t.Errorf("got live Current %q, want build-b", service.current)
	}
	var saved workerDeploymentCurrentModel
	if diagnostics := response.State.Get(t.Context(), &saved); diagnostics.HasError() {
		t.Fatal(diagnostics)
	}
	if saved.BuildID.ValueString() != "build-b" || saved.Ramping != nil {
		t.Errorf("got state Build ID %s, ramping %v; want build-b and no ramp", saved.BuildID, saved.Ramping)
	}
}
