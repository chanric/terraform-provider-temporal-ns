package provider

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
)

var _ resource.ResourceWithImportState = &workerDeploymentCurrentResource{}

type workerDeploymentCurrentResource struct {
	workerDeploymentConnection
}

type workerDeploymentCurrentModel struct {
	DeploymentName types.String `tfsdk:"deployment_name"`
	BuildID        types.String `tfsdk:"build_id"`
	AllowNoPollers types.Bool   `tfsdk:"allow_no_pollers"`
}

func (*workerDeploymentCurrentResource) Metadata(_ context.Context, request resource.MetadataRequest, response *resource.MetadataResponse) {
	response.TypeName = request.ProviderTypeName + "_worker_deployment_current"
}

func (*workerDeploymentCurrentResource) Schema(_ context.Context, _ resource.SchemaRequest, response *resource.SchemaResponse) {
	response.Schema = schema.Schema{
		Description: "Manages the Current Version of a Temporal Worker Deployment. Use one resource per Deployment. " +
			"Changing the Build ID waits up to five minutes for its Workers to poll the Task Queues the Current Version is serving.",
		Attributes: map[string]schema.Attribute{
			"deployment_name": schema.StringAttribute{
				Required: true, Description: "Name of the Worker Deployment.",
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"build_id": schema.StringAttribute{
				Required: true, Description: "Build ID that should receive new Workflows by default.",
			},
			"allow_no_pollers": schema.BoolAttribute{
				Optional: true, Description: "Allow promotion before pollers are seen, for example when Serverless Workers scale from zero.",
			},
		},
	}
}

func (r *workerDeploymentCurrentResource) Create(ctx context.Context, request resource.CreateRequest, response *resource.CreateResponse) {
	var plannedRouting workerDeploymentCurrentModel
	response.Diagnostics.Append(request.Plan.Get(ctx, &plannedRouting)...)
	if response.Diagnostics.HasError() {
		return
	}
	if err := r.applyCurrentVersion(ctx, plannedRouting); err != nil {
		response.Diagnostics.AddError("Set Current Temporal Worker Deployment Version", err.Error())
		return
	}
	response.Diagnostics.Append(response.State.Set(ctx, &plannedRouting)...)
}

func (r *workerDeploymentCurrentResource) Read(ctx context.Context, request resource.ReadRequest, response *resource.ReadResponse) {
	var stateRouting workerDeploymentCurrentModel
	response.Diagnostics.Append(request.State.Get(ctx, &stateRouting)...)
	if response.Diagnostics.HasError() {
		return
	}
	deployment, err := r.describeDeployment(ctx, stateRouting.DeploymentName.ValueString())
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		response.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		response.Diagnostics.AddError("Read Current Temporal Worker Deployment Version", err.Error())
		return
	}
	buildID := deployment.GetWorkerDeploymentInfo().GetRoutingConfig().GetCurrentDeploymentVersion().GetBuildId()
	if buildID == "" {
		response.State.RemoveResource(ctx)
		return
	}
	stateRouting.BuildID = types.StringValue(buildID)
	response.Diagnostics.Append(response.State.Set(ctx, &stateRouting)...)
}

func (r *workerDeploymentCurrentResource) Update(ctx context.Context, request resource.UpdateRequest, response *resource.UpdateResponse) {
	var plannedRouting workerDeploymentCurrentModel
	response.Diagnostics.Append(request.Plan.Get(ctx, &plannedRouting)...)
	if response.Diagnostics.HasError() {
		return
	}
	if err := r.applyCurrentVersion(ctx, plannedRouting); err != nil {
		response.Diagnostics.AddError("Set Current Temporal Worker Deployment Version", err.Error())
		return
	}
	response.Diagnostics.Append(response.State.Set(ctx, &plannedRouting)...)
}

func (r *workerDeploymentCurrentResource) Delete(ctx context.Context, request resource.DeleteRequest, response *resource.DeleteResponse) {
	var stateRouting workerDeploymentCurrentModel
	response.Diagnostics.Append(request.State.Get(ctx, &stateRouting)...)
	if response.Diagnostics.HasError() {
		return
	}
	deploymentName := stateRouting.DeploymentName.ValueString()
	deployment, err := r.describeDeployment(ctx, deploymentName)
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		return
	}
	if err != nil {
		response.Diagnostics.AddError("Read Current Temporal Worker Deployment Version before clearing routing", err.Error())
		return
	}
	currentBuildID := deployment.GetWorkerDeploymentInfo().GetRoutingConfig().GetCurrentDeploymentVersion().GetBuildId()
	if currentBuildID == "" || currentBuildID != stateRouting.BuildID.ValueString() {
		return
	}
	_, err = r.workflowService.SetWorkerDeploymentCurrentVersion(ctx, &workflowservice.SetWorkerDeploymentCurrentVersionRequest{
		Namespace:      r.namespace,
		DeploymentName: deploymentName,
		ConflictToken:  deployment.GetConflictToken(),
	})
	if err != nil && !errors.As(err, &notFound) {
		response.Diagnostics.AddError("Clear Current Temporal Worker Deployment Version", err.Error())
	}
}

func (*workerDeploymentCurrentResource) ImportState(ctx context.Context, request resource.ImportStateRequest, response *resource.ImportStateResponse) {
	if !validWorkerDeploymentName(request.ID) {
		response.Diagnostics.AddError("Invalid import ID", "Use the Worker Deployment name.")
		return
	}
	resource.ImportStatePassthroughID(ctx, path.Root("deployment_name"), request, response)
}

func (r *workerDeploymentCurrentResource) describeDeployment(ctx context.Context, deploymentName string) (*workflowservice.DescribeWorkerDeploymentResponse, error) {
	return r.workflowService.DescribeWorkerDeployment(ctx, &workflowservice.DescribeWorkerDeploymentRequest{
		Namespace:      r.namespace,
		DeploymentName: deploymentName,
	})
}

// applyCurrentVersion promotes a version. Temporal refuses while the version has yet to poll a Task Queue that
// the Current Version is serving, so it retries to give a newly registered version time to start its Workers.
func (r *workerDeploymentCurrentResource) applyCurrentVersion(ctx context.Context, routing workerDeploymentCurrentModel) error {
	deadline, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	for {
		err := r.setCurrentVersion(ctx, routing)
		if err == nil || !strings.Contains(err.Error(), "missing active task queues") {
			return err
		}
		select {
		case <-deadline.Done():
			return err
		case <-time.After(5 * time.Second):
		}
	}
}

func (r *workerDeploymentCurrentResource) setCurrentVersion(ctx context.Context, routing workerDeploymentCurrentModel) error {
	deploymentName, buildID := routing.DeploymentName.ValueString(), routing.BuildID.ValueString()
	if !validWorkerDeploymentName(deploymentName) || strings.TrimSpace(buildID) == "" {
		return serviceerror.NewInvalidArgument("Set a valid deployment_name and a non-empty build_id.")
	}
	deployment, err := r.describeDeployment(ctx, deploymentName)
	if err != nil {
		return err
	}
	if deployment.GetWorkerDeploymentInfo().GetRoutingConfig().GetCurrentDeploymentVersion().GetBuildId() == buildID {
		return nil
	}
	_, err = r.workflowService.SetWorkerDeploymentCurrentVersion(ctx, &workflowservice.SetWorkerDeploymentCurrentVersionRequest{
		Namespace:      r.namespace,
		DeploymentName: deploymentName,
		BuildId:        buildID,
		ConflictToken:  deployment.GetConflictToken(),
		AllowNoPollers: routing.AllowNoPollers.ValueBool(),
	})
	return err
}
