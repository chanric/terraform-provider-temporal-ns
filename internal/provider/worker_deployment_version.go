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

const (
	defaultScalingGroup = "default"
	lambdaProviderType  = "aws-lambda"
)

var (
	_ resource.ResourceWithConfigure      = &workerDeploymentVersionResource{}
	_ resource.ResourceWithValidateConfig = &workerDeploymentVersionResource{}
	_ resource.ResourceWithImportState    = &workerDeploymentVersionResource{}

	publishedLambdaARNPattern = regexp.MustCompile(`^arn:aws(?:-[a-z0-9-]+)?:lambda:[a-z0-9-]+:[0-9]{12}:function:[a-zA-Z0-9_-]+:[1-9][0-9]*$`)
	invocationRoleARNPattern  = regexp.MustCompile(`^arn:aws(?:-[a-z0-9-]+)?:iam::[0-9]{12}:role/[a-zA-Z0-9_+=,.@/-]+$`)
)

type workerDeploymentVersionResource struct {
	workflowServiceConnection
}

type workerDeploymentVersionModel struct {
	DeploymentName types.String               `tfsdk:"deployment_name"`
	BuildID        types.String               `tfsdk:"build_id"`
	ScalingGroup   *lambdaScalingGroupModel   `tfsdk:"scaling_group"`
	CloudRun       *cloudRunScalingGroupModel `tfsdk:"cloud_run"`
	Metadata       map[string]types.String    `tfsdk:"metadata"`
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
		Description: "A version in an existing Temporal Worker Deployment with one AWS Lambda or Google Cloud Run scaling group.",
		Attributes: map[string]schema.Attribute{
			"deployment_name": schema.StringAttribute{
				Required:      true,
				Description:   "Name of the existing Temporal Worker Deployment.",
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"build_id": schema.StringAttribute{
				Required:      true,
				Description:   "Build ID configured in the deployed Worker. Changing it creates a different Temporal version.",
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"cloud_run": cloudRunScalingGroupSchema(),
			"metadata": schema.MapAttribute{
				Optional: true, ElementType: types.StringType,
				Description: "Text values to attach to the version, such as a commit or a release URL. Entries with other keys are left alone.",
			},
			"scaling_group": schema.SingleNestedAttribute{
				Optional:    true,
				Description: "The default Temporal scaling group for AWS Lambda. Set either scaling_group or cloud_run.",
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

func (*workerDeploymentVersionResource) ValidateConfig(ctx context.Context, request resource.ValidateConfigRequest, response *resource.ValidateConfigResponse) {
	var lambdaGroup, cloudRunGroup types.Object
	response.Diagnostics.Append(request.Config.GetAttribute(ctx, path.Root("scaling_group"), &lambdaGroup)...)
	response.Diagnostics.Append(request.Config.GetAttribute(ctx, path.Root("cloud_run"), &cloudRunGroup)...)
	if response.Diagnostics.HasError() || lambdaGroup.IsUnknown() || cloudRunGroup.IsUnknown() {
		return
	}
	if lambdaGroup.IsNull() == cloudRunGroup.IsNull() {
		response.Diagnostics.AddError("Invalid Temporal scaling group", "Set exactly one of scaling_group for AWS Lambda or cloud_run for Google Cloud Run.")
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
	scalingGroup, err := plannedVersion.toComputeScalingGroup()
	if err != nil {
		response.Diagnostics.AddError("Invalid Temporal scaling group", err.Error())
		return
	}
	for key, value := range plannedVersion.Metadata {
		if value.IsNull() {
			response.Diagnostics.AddAttributeError(path.Root("metadata").AtMapKey(key), "Invalid metadata", "Set a string, or remove the key.")
			return
		}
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
	if err := r.updateMetadata(ctx, plannedVersion, nil); err != nil {
		response.Diagnostics.AddError("Set Temporal Worker Deployment Version metadata", err.Error())
		plannedVersion.Metadata = nil
	}
	response.Diagnostics.Append(response.State.Set(ctx, &plannedVersion)...)
}

func (r *workerDeploymentVersionResource) createVersion(ctx context.Context, versionRequest *workflowservice.CreateWorkerDeploymentVersionRequest) error {
	scalingGroup := versionRequest.GetComputeConfig().GetScalingGroups()[defaultScalingGroup]
	return retryComputeAccessDenied(ctx, scalingGroup.GetProvider().GetType(), func() error {
		_, err := r.workflowService.CreateWorkerDeploymentVersion(ctx, versionRequest)
		return err
	})
}

// retryComputeAccessDenied retries the access check while IAM grants propagate.
func retryComputeAccessDenied(ctx context.Context, providerType string, call func() error) error {
	const maxRetryDelay = 32 * time.Second
	retryBudget := 62 * time.Second
	if providerType == cloudRunProviderType {
		retryBudget = 3 * time.Minute
	}

	retryDelay := 2 * time.Second
	for {
		err := call()
		if err == nil || retryBudget == 0 || !isComputeAccessDenied(providerType, err) {
			return err
		}
		delay := min(retryDelay, retryBudget)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
			retryBudget -= delay
			retryDelay = min(retryDelay*2, maxRetryDelay)
		}
	}
}

func isComputeAccessDenied(providerType string, err error) bool {
	message := err.Error()
	switch providerType {
	case lambdaProviderType:
		return strings.Contains(message, "AccessDenied")
	case cloudRunProviderType:
		return strings.Contains(message, "PERMISSION_DENIED") || strings.Contains(message, "PermissionDenied") ||
			strings.Contains(message, "status code 403") || strings.Contains(message, "Error 403")
	default:
		return false
	}
}

func (r *workerDeploymentVersionResource) Read(ctx context.Context, request resource.ReadRequest, response *resource.ReadResponse) {
	var stateVersion workerDeploymentVersionModel
	response.Diagnostics.Append(request.State.Get(ctx, &stateVersion)...)
	if response.Diagnostics.HasError() {
		return
	}
	versionInfo, err := r.describeVersion(ctx, stateVersion)
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		response.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		response.Diagnostics.AddError("Read Temporal Worker Deployment Version", err.Error())
		return
	}
	scalingGroup, err := defaultScalingGroupFromVersion(versionInfo)
	if err != nil {
		response.Diagnostics.AddError("Read Temporal scaling group", err.Error())
		return
	}
	err = stateVersion.setComputeScalingGroup(scalingGroup)
	if err != nil {
		response.Diagnostics.AddError("Read Temporal scaling group", err.Error())
		return
	}
	stateVersion.Metadata = refreshVersionMetadata(stateVersion.Metadata, versionInfo.GetMetadata())
	response.Diagnostics.Append(response.State.Set(ctx, &stateVersion)...)
}

func (r *workerDeploymentVersionResource) Update(ctx context.Context, request resource.UpdateRequest, response *resource.UpdateResponse) {
	var plannedVersion, stateVersion workerDeploymentVersionModel
	response.Diagnostics.Append(request.Plan.Get(ctx, &plannedVersion)...)
	response.Diagnostics.Append(request.State.Get(ctx, &stateVersion)...)
	if response.Diagnostics.HasError() {
		return
	}
	scalingGroup, err := plannedVersion.toComputeScalingGroup()
	if err != nil {
		response.Diagnostics.AddError("Invalid Temporal scaling group", err.Error())
		return
	}
	currentGroup, err := r.describeScalingGroup(ctx, plannedVersion)
	if err != nil {
		response.Diagnostics.AddError("Read Temporal scaling group before update", err.Error())
		return
	}
	paths, err := plannedVersion.updateMaskPaths(scalingGroup, currentGroup)
	if err != nil {
		response.Diagnostics.AddError("Read Temporal scaling group before update", err.Error())
		return
	}
	if err := r.updateMetadata(ctx, plannedVersion, stateVersion.Metadata); err != nil {
		response.Diagnostics.AddError("Update Temporal Worker Deployment Version metadata", err.Error())
		return
	}
	// Record the metadata now in case the scaling group update fails.
	response.Diagnostics.Append(response.State.SetAttribute(ctx, path.Root("metadata"), plannedVersion.Metadata)...)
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
	err = retryComputeAccessDenied(ctx, scalingGroup.GetProvider().GetType(), func() error {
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

func (model workerDeploymentVersionModel) toComputeScalingGroup() (*computepb.ComputeConfigScalingGroup, error) {
	if (model.ScalingGroup == nil) == (model.CloudRun == nil) {
		return nil, fmt.Errorf("set exactly one of scaling_group for AWS Lambda or cloud_run for Google Cloud Run")
	}
	if model.CloudRun != nil {
		return model.CloudRun.toComputeScalingGroup()
	}
	return model.ScalingGroup.toComputeScalingGroup()
}

func (model *workerDeploymentVersionModel) setComputeScalingGroup(group *computepb.ComputeConfigScalingGroup) error {
	model.ScalingGroup = nil
	model.CloudRun = nil

	var err error
	if group.GetProvider().GetType() == cloudRunProviderType {
		model.CloudRun, err = cloudRunScalingGroupFromCompute(group)
	} else {
		model.ScalingGroup, err = lambdaScalingGroupFromCompute(group)
	}
	return err
}

func (model workerDeploymentVersionModel) updateMaskPaths(desiredGroup, currentGroup *computepb.ComputeConfigScalingGroup) ([]string, error) {
	if desiredGroup.GetProvider().GetType() != currentGroup.GetProvider().GetType() {
		return []string{"provider.type", "provider.details", "scaler.type", "scaler.details"}, nil
	}
	if model.CloudRun != nil {
		return cloudRunUpdateMaskPaths(desiredGroup, currentGroup)
	}
	currentSettings, err := lambdaScalingGroupFromCompute(currentGroup)
	if err != nil {
		return nil, err
	}
	return model.ScalingGroup.updateMaskPaths(currentSettings), nil
}

func (model workerDeploymentVersionModel) deploymentVersion() *deploymentpb.WorkerDeploymentVersion {
	return &deploymentpb.WorkerDeploymentVersion{
		DeploymentName: model.DeploymentName.ValueString(),
		BuildId:        model.BuildID.ValueString(),
	}
}

func (r *workerDeploymentVersionResource) describeVersion(ctx context.Context, model workerDeploymentVersionModel) (*deploymentpb.WorkerDeploymentVersionInfo, error) {
	response, err := r.workflowService.DescribeWorkerDeploymentVersion(ctx, &workflowservice.DescribeWorkerDeploymentVersionRequest{
		Namespace:         r.namespace,
		DeploymentVersion: model.deploymentVersion(),
	})
	return response.GetWorkerDeploymentVersionInfo(), err
}

func (r *workerDeploymentVersionResource) describeScalingGroup(ctx context.Context, model workerDeploymentVersionModel) (*computepb.ComputeConfigScalingGroup, error) {
	versionInfo, err := r.describeVersion(ctx, model)
	if err != nil {
		return nil, err
	}
	return defaultScalingGroupFromVersion(versionInfo)
}

func defaultScalingGroupFromVersion(versionInfo *deploymentpb.WorkerDeploymentVersionInfo) (*computepb.ComputeConfigScalingGroup, error) {
	scalingGroups := versionInfo.GetComputeConfig().GetScalingGroups()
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
		Provider: &computepb.ComputeProvider{Type: lambdaProviderType, Details: details},
		Scaler:   &computepb.ComputeScaler{Type: "no-sync", Details: scalerDetails},
	}, nil
}

func (model *lambdaScalingGroupModel) updateMaskPaths(current *lambdaScalingGroupModel) []string {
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
	if provider.GetType() != lambdaProviderType || provider.GetDetails() == nil || scaler.GetType() != "no-sync" ||
		len(group.GetTaskQueueTypes()) != 0 || provider.GetNexusEndpoint() != "" {
		return nil, fmt.Errorf("expected the default AWS Lambda scaling group with the no-sync scaler and no Task Queue type filter")
	}
	var details lambdaProviderDetails
	if err := converter.GetDefaultDataConverter().FromPayload(provider.GetDetails(), &details); err != nil {
		return nil, fmt.Errorf("decode AWS Lambda compute configuration: %w", err)
	}
	if details.FunctionARN == "" || details.InvocationRoleARN == "" || details.ExternalID == "" {
		return nil, fmt.Errorf("the scaling group Temporal returned is missing the Lambda ARN, invocation role ARN, or External ID")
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
