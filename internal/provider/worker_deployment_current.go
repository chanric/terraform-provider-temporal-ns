package provider

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
	deploymentpb "go.temporal.io/api/deployment/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

var (
	_ resource.ResourceWithValidateConfig = &workerDeploymentCurrentResource{}
	_ resource.ResourceWithImportState    = &workerDeploymentCurrentResource{}
)

type workerDeploymentCurrentResource struct {
	workflowServiceConnection
}

type workerDeploymentCurrentModel struct {
	DeploymentName types.String         `tfsdk:"deployment_name"`
	BuildID        types.String         `tfsdk:"build_id"`
	AllowNoPollers types.Bool           `tfsdk:"allow_no_pollers"`
	Ramping        *rampingVersionModel `tfsdk:"ramping"`
}

type rampingVersionModel struct {
	BuildID    types.String  `tfsdk:"build_id"`
	Percentage types.Float64 `tfsdk:"percentage"`
}

func (*workerDeploymentCurrentResource) Metadata(_ context.Context, request resource.MetadataRequest, response *resource.MetadataResponse) {
	response.TypeName = request.ProviderTypeName + "_worker_deployment_current"
}

func (*workerDeploymentCurrentResource) Schema(_ context.Context, _ resource.SchemaRequest, response *resource.SchemaResponse) {
	response.Schema = schema.Schema{
		Description: "Manages the Current Version of a Temporal Worker Deployment and, optionally, its Ramping Version. Use one resource per Deployment. " +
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
			"ramping": schema.SingleNestedAttribute{
				Optional: true,
				Description: "Sends a share of new Workflows to a second version. Omit it to leave ramps set outside Terraform alone. Removing it stops the ramp it managed. " +
					"To promote the version, move its Build ID to the top-level build_id and remove this block.",
				Attributes: map[string]schema.Attribute{
					"build_id": schema.StringAttribute{
						Required: true, Description: "Build ID to ramp. It must differ from the Current Version's Build ID.",
					},
					"percentage": schema.Float64Attribute{
						Required: true, Description: "Percentage of new Workflows sent to the version, from 0 to 100.",
					},
				},
			},
		},
	}
}

func (*workerDeploymentCurrentResource) ValidateConfig(ctx context.Context, request resource.ValidateConfigRequest, response *resource.ValidateConfigResponse) {
	var ramping types.Object
	response.Diagnostics.Append(request.Config.GetAttribute(ctx, path.Root("ramping"), &ramping)...)
	if response.Diagnostics.HasError() || ramping.IsNull() || ramping.IsUnknown() {
		return
	}
	var currentBuildID, rampingBuildID types.String
	var percentage types.Float64
	response.Diagnostics.Append(request.Config.GetAttribute(ctx, path.Root("build_id"), &currentBuildID)...)
	response.Diagnostics.Append(request.Config.GetAttribute(ctx, path.Root("ramping").AtName("build_id"), &rampingBuildID)...)
	response.Diagnostics.Append(request.Config.GetAttribute(ctx, path.Root("ramping").AtName("percentage"), &percentage)...)
	if response.Diagnostics.HasError() {
		return
	}
	if !percentage.IsUnknown() && (percentage.ValueFloat64() < 0 || percentage.ValueFloat64() > 100) {
		response.Diagnostics.AddAttributeError(path.Root("ramping").AtName("percentage"), "Invalid ramp percentage", "Set percentage from 0 to 100.")
	}
	if rampingBuildID.IsUnknown() {
		return
	}
	if strings.TrimSpace(rampingBuildID.ValueString()) == "" {
		response.Diagnostics.AddAttributeError(path.Root("ramping").AtName("build_id"), "Invalid Ramping Version", "Set a non-empty build_id.")
	} else if !currentBuildID.IsUnknown() && rampingBuildID.Equal(currentBuildID) {
		response.Diagnostics.AddAttributeError(path.Root("ramping").AtName("build_id"), "Invalid Ramping Version", "The Ramping Version must differ from the Current Version.")
	}
}

func (r *workerDeploymentCurrentResource) Create(ctx context.Context, request resource.CreateRequest, response *resource.CreateResponse) {
	var plannedRouting workerDeploymentCurrentModel
	response.Diagnostics.Append(request.Plan.Get(ctx, &plannedRouting)...)
	if response.Diagnostics.HasError() {
		return
	}
	previousRouting, err := r.applyCurrentVersion(ctx, plannedRouting)
	if err != nil {
		response.Diagnostics.AddError("Set Current Temporal Worker Deployment Version", err.Error())
		return
	}
	if plannedRouting.Ramping != nil {
		promoted, err := r.describeDeployment(ctx, plannedRouting.DeploymentName.ValueString())
		if err == nil {
			err = r.applyRampingVersion(ctx, plannedRouting)
		}
		if err != nil {
			response.Diagnostics.AddError("Set Ramping Temporal Worker Deployment Version", err.Error())
			// Saving state here would taint the resource, and replacing it would clear the live route.
			if err := r.restoreRouting(ctx, plannedRouting, previousRouting, promoted.GetWorkerDeploymentInfo().GetRoutingConfig()); err != nil {
				response.Diagnostics.AddError("Restore previous Temporal Worker Deployment routing", fmt.Sprintf(
					"%s. Check the Deployment's routing. Terraform isn't tracking it.", err))
			}
			return
		}
	}
	response.Diagnostics.Append(response.State.Set(ctx, &plannedRouting)...)
}

// restoreRouting undoes this resource's promotion. It fails if the routing has changed since then. A nil previous
// routing means the version was already Current.
func (r *workerDeploymentCurrentResource) restoreRouting(ctx context.Context, planned workerDeploymentCurrentModel, previous, promoted *deploymentpb.RoutingConfig) error {
	if previous == nil {
		return nil
	}
	// Restore the route even when Terraform is interrupted.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	deploymentName, promotedBuildID := planned.DeploymentName.ValueString(), planned.BuildID.ValueString()
	deployment, err := r.describeDeployment(ctx, deploymentName)
	if err != nil {
		return err
	}
	// Compare the routing instead of the conflict token, which also changes when Workers start.
	if promoted.GetCurrentDeploymentVersion().GetBuildId() != promotedBuildID ||
		!proto.Equal(deployment.GetWorkerDeploymentInfo().GetRoutingConfig(), promoted) {
		return fmt.Errorf("the routing changed after Terraform made %s Current, so it wasn't restored", promotedBuildID)
	}
	restored, err := r.workflowService.SetWorkerDeploymentCurrentVersion(ctx, &workflowservice.SetWorkerDeploymentCurrentVersionRequest{
		Namespace:      r.namespace,
		DeploymentName: deploymentName,
		BuildId:        previous.GetCurrentDeploymentVersion().GetBuildId(),
		ConflictToken:  deployment.GetConflictToken(),
		AllowNoPollers: true,
	})
	// Promoting the Ramping Version cleared its ramp.
	if err != nil || previous.GetRampingDeploymentVersion().GetBuildId() != promotedBuildID {
		return err
	}
	_, err = r.workflowService.SetWorkerDeploymentRampingVersion(ctx, &workflowservice.SetWorkerDeploymentRampingVersionRequest{
		Namespace:      r.namespace,
		DeploymentName: deploymentName,
		BuildId:        promotedBuildID,
		Percentage:     previous.GetRampingVersionPercentage(),
		ConflictToken:  restored.GetConflictToken(),
		AllowNoPollers: true,
	})
	return err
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
	routing := deployment.GetWorkerDeploymentInfo().GetRoutingConfig()
	if stateRouting.Ramping != nil {
		stateRouting.Ramping = refreshRampingVersion(stateRouting.Ramping, routing)
	}
	// Keep tracking a managed ramp when the Current Version is cleared, so Terraform can still stop it.
	buildID := routing.GetCurrentDeploymentVersion().GetBuildId()
	if buildID == "" && stateRouting.Ramping == nil {
		response.State.RemoveResource(ctx)
		return
	}
	stateRouting.BuildID = types.StringValue(buildID)
	response.Diagnostics.Append(response.State.Set(ctx, &stateRouting)...)
}

func (r *workerDeploymentCurrentResource) Update(ctx context.Context, request resource.UpdateRequest, response *resource.UpdateResponse) {
	var plannedRouting, stateRouting workerDeploymentCurrentModel
	response.Diagnostics.Append(request.Plan.Get(ctx, &plannedRouting)...)
	response.Diagnostics.Append(request.State.Get(ctx, &stateRouting)...)
	if response.Diagnostics.HasError() {
		return
	}
	if _, err := r.applyCurrentVersion(ctx, plannedRouting); err != nil {
		response.Diagnostics.AddError("Set Current Temporal Worker Deployment Version", err.Error())
		return
	}
	// Record the promotion now in case the ramp change fails.
	response.Diagnostics.Append(response.State.SetAttribute(ctx, path.Root("build_id"), plannedRouting.BuildID)...)
	// Promoting the Ramping Version clears its ramp.
	if stateRouting.Ramping != nil && stateRouting.Ramping.BuildID.Equal(plannedRouting.BuildID) {
		var noRamp *rampingVersionModel
		response.Diagnostics.Append(response.State.SetAttribute(ctx, path.Root("ramping"), noRamp)...)
	}
	if plannedRouting.Ramping != nil {
		if err := r.applyRampingVersion(ctx, plannedRouting); err != nil {
			response.Diagnostics.AddError("Set Ramping Temporal Worker Deployment Version", err.Error())
			return
		}
	} else if stateRouting.Ramping != nil {
		err := r.clearRampingVersion(ctx, plannedRouting.DeploymentName.ValueString(), stateRouting.Ramping.BuildID.ValueString())
		if err != nil {
			response.Diagnostics.AddError("Clear Ramping Temporal Worker Deployment Version", err.Error())
			return
		}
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
	if stateRouting.Ramping != nil {
		if err := r.clearRampingVersion(ctx, deploymentName, stateRouting.Ramping.BuildID.ValueString()); err != nil {
			response.Diagnostics.AddError("Clear Ramping Temporal Worker Deployment Version", err.Error())
			return
		}
		deployment, err = r.describeDeployment(ctx, deploymentName)
		if err != nil {
			response.Diagnostics.AddError("Read Current Temporal Worker Deployment Version before clearing routing", err.Error())
			return
		}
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

// applyCurrentVersion promotes a version and waits for its Workers when needed. It returns the routing it replaced, or
// nil if the version was already Current.
func (r *workerDeploymentCurrentResource) applyCurrentVersion(ctx context.Context, routing workerDeploymentCurrentModel) (*deploymentpb.RoutingConfig, error) {
	var previousRouting *deploymentpb.RoutingConfig
	err := retryMissingTaskQueues(ctx, func(ctx context.Context) (err error) {
		previousRouting, err = r.setCurrentVersion(ctx, routing)
		return err
	})
	return previousRouting, err
}

// applyRampingVersion ramps a version and waits for its Workers when needed.
func (r *workerDeploymentCurrentResource) applyRampingVersion(ctx context.Context, routing workerDeploymentCurrentModel) error {
	return retryMissingTaskQueues(ctx, func(ctx context.Context) error { return r.setRampingVersion(ctx, routing) })
}

// retryMissingTaskQueues retries a routing change for up to five minutes. Temporal refuses while the version has yet to
// poll a Task Queue that the Current Version is serving, so this gives a newly registered version time to start its Workers.
func retryMissingTaskQueues(ctx context.Context, changeRouting func(context.Context) error) error {
	isMissing := func(err error) bool { return strings.Contains(err.Error(), "missing active task queues") }
	return retryTransient(ctx, 5*time.Minute, 5*time.Second, isMissing, changeRouting)
}

func (r *workerDeploymentCurrentResource) setCurrentVersion(ctx context.Context, routing workerDeploymentCurrentModel) (*deploymentpb.RoutingConfig, error) {
	deploymentName, buildID := routing.DeploymentName.ValueString(), routing.BuildID.ValueString()
	if !validWorkerDeploymentName(deploymentName) || strings.TrimSpace(buildID) == "" {
		return nil, serviceerror.NewInvalidArgument("Set a valid deployment_name and a non-empty build_id.")
	}
	deployment, err := r.describeDeployment(ctx, deploymentName)
	if err != nil {
		return nil, err
	}
	previousRouting := deployment.GetWorkerDeploymentInfo().GetRoutingConfig()
	if previousRouting.GetCurrentDeploymentVersion().GetBuildId() == buildID {
		return nil, nil
	}
	_, err = r.workflowService.SetWorkerDeploymentCurrentVersion(ctx, &workflowservice.SetWorkerDeploymentCurrentVersionRequest{
		Namespace:      r.namespace,
		DeploymentName: deploymentName,
		BuildId:        buildID,
		ConflictToken:  deployment.GetConflictToken(),
		AllowNoPollers: routing.AllowNoPollers.ValueBool(),
	})
	if previousRouting == nil {
		previousRouting = &deploymentpb.RoutingConfig{}
	}
	return previousRouting, err
}

func (r *workerDeploymentCurrentResource) setRampingVersion(ctx context.Context, routing workerDeploymentCurrentModel) error {
	deploymentName := routing.DeploymentName.ValueString()
	buildID, percentage := routing.Ramping.BuildID.ValueString(), float32(routing.Ramping.Percentage.ValueFloat64())
	deployment, err := r.describeDeployment(ctx, deploymentName)
	if err != nil {
		return err
	}
	currentRouting := deployment.GetWorkerDeploymentInfo().GetRoutingConfig()
	if currentBuildID := currentRouting.GetCurrentDeploymentVersion().GetBuildId(); currentBuildID != routing.BuildID.ValueString() {
		return fmt.Errorf("the Current Version changed to %q while Terraform was setting the ramp; plan again", currentBuildID)
	}
	if currentRouting.GetRampingDeploymentVersion().GetBuildId() == buildID && currentRouting.GetRampingVersionPercentage() == percentage {
		return nil
	}
	_, err = r.workflowService.SetWorkerDeploymentRampingVersion(ctx, &workflowservice.SetWorkerDeploymentRampingVersionRequest{
		Namespace:      r.namespace,
		DeploymentName: deploymentName,
		BuildId:        buildID,
		Percentage:     percentage,
		ConflictToken:  deployment.GetConflictToken(),
		AllowNoPollers: routing.AllowNoPollers.ValueBool(),
	})
	return err
}

// clearRampingVersion stops the ramp if it still targets the given Build ID.
func (r *workerDeploymentCurrentResource) clearRampingVersion(ctx context.Context, deploymentName, buildID string) error {
	deployment, err := r.describeDeployment(ctx, deploymentName)
	if err != nil {
		return err
	}
	if deployment.GetWorkerDeploymentInfo().GetRoutingConfig().GetRampingDeploymentVersion().GetBuildId() != buildID {
		return nil
	}
	_, err = r.workflowService.SetWorkerDeploymentRampingVersion(ctx, &workflowservice.SetWorkerDeploymentRampingVersionRequest{
		Namespace:      r.namespace,
		DeploymentName: deploymentName,
		ConflictToken:  deployment.GetConflictToken(),
	})
	return err
}

func refreshRampingVersion(previous *rampingVersionModel, routing *deploymentpb.RoutingConfig) *rampingVersionModel {
	buildID := routing.GetRampingDeploymentVersion().GetBuildId()
	if buildID == "" {
		return nil
	}
	return &rampingVersionModel{
		BuildID:    types.StringValue(buildID),
		Percentage: refreshFloat32(previous.Percentage, routing.GetRampingVersionPercentage()),
	}
}
