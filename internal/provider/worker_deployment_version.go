package provider

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
	commonpb "go.temporal.io/api/common/v1"
	computepb "go.temporal.io/api/compute/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

const defaultScalingGroup = "default"

var (
	_ resource.ResourceWithConfigure   = &workerDeploymentVersionResource{}
	_ resource.ResourceWithImportState = &workerDeploymentVersionResource{}

	publishedLambdaARNPattern = regexp.MustCompile(`^arn:aws(?:-[a-z0-9-]+)?:lambda:[a-z0-9-]+:[0-9]{12}:function:[a-zA-Z0-9_-]+:[1-9][0-9]*$`)
	invocationRoleARNPattern  = regexp.MustCompile(`^arn:aws(?:-[a-z0-9-]+)?:iam::[0-9]{12}:role/[a-zA-Z0-9_+=,.@/-]+$`)
)

type workerDeploymentVersionResource struct {
	workerDeploymentConnection
}

type workerDeploymentVersionModel struct {
	DeploymentName types.String             `tfsdk:"deployment_name"`
	BuildID        types.String             `tfsdk:"build_id"`
	ScalingGroup   *lambdaScalingGroupModel `tfsdk:"scaling_group"`
}

type lambdaScalingGroupModel struct {
	LambdaFunctionARN       types.String `tfsdk:"lambda_function_arn"`
	InvocationRoleARN       types.String `tfsdk:"invocation_role_arn"`
	ExternalID              types.String `tfsdk:"external_id"`
	ScaleUpBacklogThreshold types.Int64  `tfsdk:"scale_up_backlog_threshold"`
	ScaleUpCooloffMillis    types.Int64  `tfsdk:"scale_up_cooloff_ms"`
}

type lambdaProviderDetails struct {
	FunctionARN       string `json:"arn"`
	InvocationRoleARN string `json:"role"`
	ExternalID        string `json:"role_external_id"`
}

func (*workerDeploymentVersionResource) Metadata(_ context.Context, request resource.MetadataRequest, response *resource.MetadataResponse) {
	response.TypeName = request.ProviderTypeName + "_worker_deployment_version"
}

func (*workerDeploymentVersionResource) Schema(_ context.Context, _ resource.SchemaRequest, response *resource.SchemaResponse) {
	response.Schema = schema.Schema{
		Description: "A version in an existing Temporal Worker Deployment with one AWS Lambda scaling group.",
		Attributes: map[string]schema.Attribute{
			"deployment_name": schema.StringAttribute{
				Required:      true,
				Description:   "Name of the existing Temporal Worker Deployment.",
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"build_id": schema.StringAttribute{
				Required:      true,
				Description:   "Build ID configured in the published Lambda Worker. Changing it creates a different Temporal version.",
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"scaling_group": schema.SingleNestedAttribute{
				Required:    true,
				Description: "The Temporal scaling group named default.",
				Attributes: map[string]schema.Attribute{
					"lambda_function_arn": schema.StringAttribute{
						Required: true, Description: "Qualified ARN of a published AWS Lambda function version.",
					},
					"invocation_role_arn": schema.StringAttribute{
						Required: true, Description: "AWS IAM role that Temporal assumes to invoke the Lambda.",
					},
					"external_id": schema.StringAttribute{
						Required: true, Sensitive: true, Description: "External ID required by the invocation role trust policy.",
					},
					"scale_up_backlog_threshold": schema.Int64Attribute{
						Optional:    true,
						Description: "At each Task Queue metrics check, Temporal's no-sync scaler can start another AWS Lambda Worker if the number of queued tasks exceeds this threshold. A task arriving without a waiting Worker can trigger a start independently of this threshold. Defaults to 0.",
					},
					"scale_up_cooloff_ms": schema.Int64Attribute{
						Optional:    true,
						Description: "Minimum time in milliseconds that Temporal's no-sync scaler waits after an AWS Lambda Worker start before scaling up again for new tasks or backlog. Set to 0 to disable the wait. Defaults to 100.",
					},
				},
			},
		},
	}
}

func (r *workerDeploymentVersionResource) Create(ctx context.Context, request resource.CreateRequest, response *resource.CreateResponse) {
	var plannedVersion workerDeploymentVersionModel
	response.Diagnostics.Append(request.Plan.Get(ctx, &plannedVersion)...)
	if response.Diagnostics.HasError() {
		return
	}
	if !validWorkerDeploymentName(plannedVersion.DeploymentName.ValueString()) ||
		plannedVersion.BuildID.ValueString() == "" {
		response.Diagnostics.AddError("Invalid Temporal version", "Set a non-empty deployment_name without slashes and a non-empty build_id.")
		return
	}
	scalingGroup, err := plannedVersion.ScalingGroup.toComputeScalingGroup()
	if err != nil {
		response.Diagnostics.AddError("Invalid Temporal scaling group", err.Error())
		return
	}
	err = r.createVersion(ctx, &workflowservice.CreateWorkerDeploymentVersionRequest{
		Namespace:         r.namespace,
		DeploymentVersion: plannedVersion.deploymentVersion(),
		ComputeConfig: &computepb.ComputeConfig{
			ScalingGroups: map[string]*computepb.ComputeConfigScalingGroup{defaultScalingGroup: scalingGroup},
		},
		RequestId: uuid.NewString(),
	})
	if err != nil {
		response.Diagnostics.AddError("Create Temporal Worker Deployment Version", err.Error())
		return
	}
	response.Diagnostics.Append(response.State.Set(ctx, &plannedVersion)...)
}

func (r *workerDeploymentVersionResource) createVersion(ctx context.Context, versionRequest *workflowservice.CreateWorkerDeploymentVersionRequest) error {
	return retryLambdaAccessDenied(ctx, func() error {
		_, err := r.workflowService.CreateWorkerDeploymentVersion(ctx, versionRequest)
		return err
	})
}

// retryLambdaAccessDenied retries call for about a minute while AWS denies Temporal access to the Lambda.
// Temporal checks the invocation role when it saves a scaling group, and a role or policy created moments
// earlier can be denied until IAM applies it.
func retryLambdaAccessDenied(ctx context.Context, call func() error) error {
	retryDelay := 2 * time.Second
	for {
		err := call()
		if err == nil || retryDelay > 32*time.Second || !strings.Contains(err.Error(), "AccessDenied") {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retryDelay):
			retryDelay *= 2
		}
	}
}

func (r *workerDeploymentVersionResource) Read(ctx context.Context, request resource.ReadRequest, response *resource.ReadResponse) {
	var stateVersion workerDeploymentVersionModel
	response.Diagnostics.Append(request.State.Get(ctx, &stateVersion)...)
	if response.Diagnostics.HasError() {
		return
	}
	scalingGroup, err := r.describeScalingGroup(ctx, stateVersion)
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		response.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		response.Diagnostics.AddError("Read Temporal Worker Deployment Version", err.Error())
		return
	}
	stateVersion.ScalingGroup, err = lambdaScalingGroupFromCompute(scalingGroup)
	if err != nil {
		response.Diagnostics.AddError("Read Temporal scaling group", err.Error())
		return
	}
	response.Diagnostics.Append(response.State.Set(ctx, &stateVersion)...)
}

func (r *workerDeploymentVersionResource) Update(ctx context.Context, request resource.UpdateRequest, response *resource.UpdateResponse) {
	var plannedVersion workerDeploymentVersionModel
	response.Diagnostics.Append(request.Plan.Get(ctx, &plannedVersion)...)
	if response.Diagnostics.HasError() {
		return
	}
	scalingGroup, err := plannedVersion.ScalingGroup.toComputeScalingGroup()
	if err != nil {
		response.Diagnostics.AddError("Invalid Temporal scaling group", err.Error())
		return
	}
	currentGroup, err := r.describeScalingGroup(ctx, plannedVersion)
	if err != nil {
		response.Diagnostics.AddError("Read Temporal scaling group before update", err.Error())
		return
	}
	currentSettings, err := lambdaScalingGroupFromCompute(currentGroup)
	if err != nil {
		response.Diagnostics.AddError("Read Temporal scaling group before update", err.Error())
		return
	}
	paths := plannedVersion.ScalingGroup.updateMaskPaths(currentSettings)
	if len(paths) == 0 {
		response.Diagnostics.Append(response.State.Set(ctx, &plannedVersion)...)
		return
	}
	updateRequest := &workflowservice.UpdateWorkerDeploymentVersionComputeConfigRequest{
		Namespace:         r.namespace,
		DeploymentVersion: plannedVersion.deploymentVersion(),
		ComputeConfigScalingGroups: map[string]*computepb.ComputeConfigScalingGroupUpdate{
			defaultScalingGroup: {
				ScalingGroup: scalingGroup,
				UpdateMask:   &fieldmaskpb.FieldMask{Paths: paths},
			},
		},
		RequestId: uuid.NewString(),
	}
	err = retryLambdaAccessDenied(ctx, func() error {
		_, err := r.workflowService.UpdateWorkerDeploymentVersionComputeConfig(ctx, updateRequest)
		return err
	})
	if err != nil {
		response.Diagnostics.AddError("Update Temporal scaling group", err.Error())
		return
	}
	response.Diagnostics.Append(response.State.Set(ctx, &plannedVersion)...)
}

func (r *workerDeploymentVersionResource) Delete(ctx context.Context, request resource.DeleteRequest, response *resource.DeleteResponse) {
	var stateVersion workerDeploymentVersionModel
	response.Diagnostics.Append(request.State.Get(ctx, &stateVersion)...)
	if response.Diagnostics.HasError() {
		return
	}
	_, err := r.describeScalingGroup(ctx, stateVersion)
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		return
	}
	if err != nil {
		response.Diagnostics.AddError("Read Temporal Worker Deployment Version before delete", err.Error())
		return
	}

	err = r.deleteVersion(ctx, &workflowservice.DeleteWorkerDeploymentVersionRequest{
		Namespace:         r.namespace,
		DeploymentVersion: stateVersion.deploymentVersion(),
	})
	if err != nil && !errors.As(err, &notFound) {
		response.Diagnostics.AddError("Delete Temporal Worker Deployment Version", err.Error())
	}
}

func (r *workerDeploymentVersionResource) deleteVersion(ctx context.Context, versionRequest *workflowservice.DeleteWorkerDeploymentVersionRequest) error {
	deadline, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	retryDelay := 2 * time.Second
	for {
		_, err := r.workflowService.DeleteWorkerDeploymentVersion(deadline, versionRequest)
		if err == nil || (!strings.Contains(err.Error(), "since it is draining") && !strings.Contains(err.Error(), "since it has active pollers")) {
			return err
		}
		select {
		case <-deadline.Done():
			return err
		case <-time.After(retryDelay):
			retryDelay = 15 * time.Second
		}
	}
}

func (*workerDeploymentVersionResource) ImportState(ctx context.Context, request resource.ImportStateRequest, response *resource.ImportStateResponse) {
	deploymentName, buildID, ok := strings.Cut(request.ID, "/")
	if !ok || deploymentName == "" || buildID == "" {
		response.Diagnostics.AddError("Invalid import ID", "Use deployment_name/build_id.")
		return
	}
	response.Diagnostics.Append(response.State.SetAttribute(ctx, path.Root("deployment_name"), deploymentName)...)
	response.Diagnostics.Append(response.State.SetAttribute(ctx, path.Root("build_id"), buildID)...)
}

func (model workerDeploymentVersionModel) deploymentVersion() *deploymentpb.WorkerDeploymentVersion {
	return &deploymentpb.WorkerDeploymentVersion{
		DeploymentName: model.DeploymentName.ValueString(),
		BuildId:        model.BuildID.ValueString(),
	}
}

func (r *workerDeploymentVersionResource) describeScalingGroup(ctx context.Context, model workerDeploymentVersionModel) (*computepb.ComputeConfigScalingGroup, error) {
	response, err := r.workflowService.DescribeWorkerDeploymentVersion(ctx, &workflowservice.DescribeWorkerDeploymentVersionRequest{
		Namespace:         r.namespace,
		DeploymentVersion: model.deploymentVersion(),
	})
	if err != nil {
		return nil, err
	}
	scalingGroups := response.GetWorkerDeploymentVersionInfo().GetComputeConfig().GetScalingGroups()
	scalingGroup, hasDefault := scalingGroups[defaultScalingGroup]
	if len(scalingGroups) > 1 || (len(scalingGroups) == 1 && !hasDefault) {
		return nil, fmt.Errorf("expected the Temporal version to have only the default scaling group")
	}
	return scalingGroup, nil
}

func (model *lambdaScalingGroupModel) toComputeScalingGroup() (*computepb.ComputeConfigScalingGroup, error) {
	if model == nil {
		return nil, fmt.Errorf("scaling_group is required")
	}
	providerDetails := lambdaProviderDetails{
		FunctionARN:       model.LambdaFunctionARN.ValueString(),
		InvocationRoleARN: model.InvocationRoleARN.ValueString(),
		ExternalID:        model.ExternalID.ValueString(),
	}
	if !publishedLambdaARNPattern.MatchString(providerDetails.FunctionARN) {
		return nil, fmt.Errorf("lambda_function_arn must identify a published, numbered Lambda version")
	}
	if !invocationRoleARNPattern.MatchString(providerDetails.InvocationRoleARN) || providerDetails.ExternalID == "" {
		return nil, fmt.Errorf("set an IAM role ARN and the External ID required by its trust policy")
	}
	details, err := converter.GetDefaultDataConverter().ToPayload(providerDetails)
	if err != nil {
		return nil, err
	}
	scaler := make(map[string]int64)
	if !model.ScaleUpBacklogThreshold.IsNull() {
		scaler["scale_up_backlog_threshold"] = model.ScaleUpBacklogThreshold.ValueInt64()
	}
	if !model.ScaleUpCooloffMillis.IsNull() {
		scaler["scale_up_cooloff_ms"] = model.ScaleUpCooloffMillis.ValueInt64()
	}
	for name, value := range scaler {
		if value < 0 {
			return nil, fmt.Errorf("%s must be non-negative", name)
		}
	}
	var scalerDetails *commonpb.Payload
	if len(scaler) != 0 {
		scalerDetails, err = converter.GetDefaultDataConverter().ToPayload(scaler)
		if err != nil {
			return nil, err
		}
	}
	return &computepb.ComputeConfigScalingGroup{
		Provider: &computepb.ComputeProvider{Type: "aws-lambda", Details: details},
		Scaler:   &computepb.ComputeScaler{Type: "no-sync", Details: scalerDetails},
	}, nil
}

func (model *lambdaScalingGroupModel) updateMaskPaths(current *lambdaScalingGroupModel) []string {
	if current == nil {
		return []string{"provider.type", "provider.details", "scaler.type", "scaler.details"}
	}
	var paths []string
	if !model.LambdaFunctionARN.Equal(current.LambdaFunctionARN) ||
		!model.InvocationRoleARN.Equal(current.InvocationRoleARN) || !model.ExternalID.Equal(current.ExternalID) {
		paths = append(paths, "provider.details")
	}
	if !model.ScaleUpBacklogThreshold.Equal(current.ScaleUpBacklogThreshold) ||
		!model.ScaleUpCooloffMillis.Equal(current.ScaleUpCooloffMillis) {
		paths = append(paths, "scaler.details")
	}
	return paths
}

func lambdaScalingGroupFromCompute(group *computepb.ComputeConfigScalingGroup) (*lambdaScalingGroupModel, error) {
	if group == nil {
		return nil, nil
	}
	provider := group.GetProvider()
	scaler := group.GetScaler()
	if provider.GetType() != "aws-lambda" || provider.GetDetails() == nil || scaler.GetType() != "no-sync" ||
		len(group.GetTaskQueueTypes()) != 0 || provider.GetNexusEndpoint() != "" {
		return nil, fmt.Errorf("expected the default AWS Lambda scaling group with the no-sync scaler and no Task Queue type filter")
	}
	var details lambdaProviderDetails
	if err := converter.GetDefaultDataConverter().FromPayload(provider.GetDetails(), &details); err != nil {
		return nil, fmt.Errorf("decode AWS Lambda compute configuration: %w", err)
	}
	if details.FunctionARN == "" || details.InvocationRoleARN == "" || details.ExternalID == "" {
		return nil, fmt.Errorf("Temporal did not return the Lambda ARN, invocation role ARN, and External ID")
	}
	model := &lambdaScalingGroupModel{
		LambdaFunctionARN: types.StringValue(details.FunctionARN), InvocationRoleARN: types.StringValue(details.InvocationRoleARN),
		ExternalID: types.StringValue(details.ExternalID),
	}
	if scaler.GetDetails() != nil {
		var settings map[string]int64
		if err := converter.GetDefaultDataConverter().FromPayload(scaler.GetDetails(), &settings); err != nil {
			return nil, fmt.Errorf("decode scaler settings: %w", err)
		}
		for name, value := range settings {
			switch name {
			case "scale_up_backlog_threshold":
				model.ScaleUpBacklogThreshold = types.Int64Value(value)
			case "scale_up_cooloff_ms":
				model.ScaleUpCooloffMillis = types.Int64Value(value)
			default:
				return nil, fmt.Errorf("scaler setting %q is not supported", name)
			}
		}
	}
	return model, nil
}
