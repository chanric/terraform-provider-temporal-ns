package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/booldefault"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
	commonpb "go.temporal.io/api/common/v1"
	computepb "go.temporal.io/api/compute/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

const (
	defaultScalingGroup     = "default"
	lambdaProviderType      = "aws-lambda"
	agentCoreProviderType   = "aws-agentcore"
	noSyncScalerType        = "no-sync"
	scalingGroupRequirement = "exactly one of scaling_group (AWS Lambda), agent_core (Amazon Bedrock AgentCore), or cloud_run (Google Cloud Run)"
)

var (
	_ resource.ResourceWithConfigure      = &workerDeploymentVersionResource{}
	_ resource.ResourceWithValidateConfig = &workerDeploymentVersionResource{}
	_ resource.ResourceWithImportState    = &workerDeploymentVersionResource{}

	publishedLambdaARNPattern   = regexp.MustCompile(`^arn:aws(?:-[a-z0-9-]+)?:lambda:[a-z0-9-]+:[0-9]{12}:function:[a-zA-Z0-9_-]+:[1-9][0-9]*$`)
	agentCoreEndpointARNPattern = regexp.MustCompile(`^arn:aws(?:-[a-z0-9-]+)?:bedrock-agentcore:[a-z0-9-]+:[0-9]{12}:runtime/[a-zA-Z][a-zA-Z0-9_]{0,47}-[a-zA-Z0-9]{10}/runtime-endpoint/[a-zA-Z][a-zA-Z0-9_]{0,47}$`)
	invocationRoleARNPattern    = regexp.MustCompile(`^arn:aws(?:-[a-z0-9-]+)?:iam::[0-9]{12}:role/[a-zA-Z0-9_+=,.@/-]+$`)
)

type workerDeploymentVersionResource struct {
	workflowServiceConnection
}

type workerDeploymentVersionModel struct {
	WaitForTaskQueues types.Bool                  `tfsdk:"wait_for_task_queues"`
	DeploymentName    types.String                `tfsdk:"deployment_name"`
	BuildID           types.String                `tfsdk:"build_id"`
	ScalingGroup      *lambdaScalingGroupModel    `tfsdk:"scaling_group"`
	AgentCore         *agentCoreScalingGroupModel `tfsdk:"agent_core"`
	CloudRun          *cloudRunScalingGroupModel  `tfsdk:"cloud_run"`
	Metadata          map[string]types.String     `tfsdk:"metadata"`
}

type lambdaScalingGroupModel struct {
	LambdaFunctionARN types.String `tfsdk:"lambda_function_arn"`
	awsInvocationSettings
}

type agentCoreScalingGroupModel struct {
	EndpointARN types.String `tfsdk:"endpoint_arn"`
	awsInvocationSettings
}

type awsInvocationSettings struct {
	InvocationRoleARN       types.String `tfsdk:"invocation_role_arn"`
	ExternalID              types.String `tfsdk:"external_id"`
	ScaleUpBacklogThreshold types.Int64  `tfsdk:"scale_up_backlog_threshold"`
	ScaleUpCooloffMillis    types.Int64  `tfsdk:"scale_up_cooloff_ms"`
}

type awsProviderDetails struct {
	FunctionARN       string `json:"arn,omitempty"`
	EndpointARN       string `json:"endpoint_arn,omitempty"`
	InvocationRoleARN string `json:"role"`
	ExternalID        string `json:"role_external_id"`
}

func (*workerDeploymentVersionResource) Metadata(_ context.Context, request resource.MetadataRequest, response *resource.MetadataResponse) {
	response.TypeName = request.ProviderTypeName + "_worker_deployment_version"
}

func (*workerDeploymentVersionResource) Schema(_ context.Context, _ resource.SchemaRequest, response *resource.SchemaResponse) {
	response.Schema = schema.Schema{
		Description: "A version in an existing Temporal Worker Deployment. Set " + scalingGroupRequirement + ".",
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
			"wait_for_task_queues": schema.BoolAttribute{
				Optional:    true,
				Computed:    true,
				Default:     booldefault.StaticBool(true),
				Description: "Defaults to true. Wait up to five minutes for this Build ID to register at least one Task Queue on creation or when re-enabled. Set to false if the Worker starts in a later deployment step. A registered queue can have zero active pollers.",
			},
			"cloud_run": cloudRunScalingGroupSchema(),
			"metadata": schema.MapAttribute{
				Optional: true, ElementType: types.StringType,
				Description: "Text values to attach to the version, such as a commit or a release URL. Entries with other keys are left alone.",
			},
			"scaling_group": awsScalingGroupSchema("AWS Lambda", "lambda_function_arn", "Qualified ARN of a published AWS Lambda function version."),
			"agent_core":    awsScalingGroupSchema("Amazon Bedrock AgentCore", "endpoint_arn", "ARN of the AgentCore Runtime endpoint for this Build ID. The endpoint must be READY."),
		},
	}
}

func awsScalingGroupSchema(service, arnAttribute, arnDescription string) schema.SingleNestedAttribute {
	return schema.SingleNestedAttribute{
		Optional:    true,
		Description: "The default Temporal scaling group for " + service + ".",
		Attributes: map[string]schema.Attribute{
			arnAttribute: schema.StringAttribute{Required: true, Description: arnDescription},
			"invocation_role_arn": schema.StringAttribute{
				Required: true, Description: "AWS IAM role that Temporal assumes to invoke " + service + ".",
			},
			"external_id": schema.StringAttribute{
				Required: true, Sensitive: true, Description: "External ID required by the invocation role trust policy.",
			},
			"scale_up_backlog_threshold": schema.Int64Attribute{
				Optional:    true,
				Description: "At each Task Queue metrics check, Temporal's no-sync scaler can start another Worker if the number of queued tasks exceeds this threshold. A task arriving without a waiting Worker can trigger a start independently of this threshold. Defaults to 0.",
			},
			"scale_up_cooloff_ms": schema.Int64Attribute{
				Optional:    true,
				Description: "Minimum time in milliseconds that Temporal's no-sync scaler waits after a Worker start before scaling up again for new tasks or backlog. Set to 0 to disable the wait. Defaults to 100. Temporal rejects values above its metrics poll interval, 60000 by default.",
			},
		},
	}
}

func (*workerDeploymentVersionResource) ValidateConfig(ctx context.Context, request resource.ValidateConfigRequest, response *resource.ValidateConfigResponse) {
	configured := 0
	unknown := false
	for _, name := range []string{"scaling_group", "agent_core", "cloud_run"} {
		var group types.Object
		response.Diagnostics.Append(request.Config.GetAttribute(ctx, path.Root(name), &group)...)
		if response.Diagnostics.HasError() {
			return
		}
		if group.IsUnknown() {
			unknown = true
		} else if !group.IsNull() {
			configured++
			response.Diagnostics.Append(validateAWSScalingGroup(name, group)...)
		}
	}
	if configured > 1 || (configured == 0 && !unknown) {
		response.Diagnostics.AddError("Invalid Temporal scaling group", "Set "+scalingGroupRequirement+".")
	}
}

// validateAWSScalingGroup checks the known values of an AWS scaling group. It skips other groups.
func validateAWSScalingGroup(name string, group types.Object) diag.Diagnostics {
	var diagnostics diag.Diagnostics
	attributes := group.Attributes()
	check := func(attribute string, validate func(string) error) {
		value, ok := attributes[attribute].(types.String)
		if !ok || value.IsNull() || value.IsUnknown() {
			return
		}
		if err := validate(value.ValueString()); err != nil {
			diagnostics.AddAttributeError(path.Root(name).AtName(attribute), "Invalid "+attribute, err.Error())
		}
	}
	switch name {
	case "scaling_group":
		check("lambda_function_arn", validateLambdaARN)
	case "agent_core":
		check("endpoint_arn", validateAgentCoreEndpointARN)
	default:
		return nil
	}
	check("invocation_role_arn", validateInvocationRoleARN)
	check("external_id", validateExternalID)
	for _, attribute := range []string{"scale_up_backlog_threshold", "scale_up_cooloff_ms"} {
		if value, ok := attributes[attribute].(types.Int64); ok && value.ValueInt64() < 0 {
			diagnostics.AddAttributeError(path.Root(name).AtName(attribute), "Invalid "+attribute, "Use a value of 0 or more.")
		}
	}
	return diagnostics
}

func validateLambdaARN(arn string) error {
	if !publishedLambdaARNPattern.MatchString(arn) {
		return errors.New("lambda_function_arn must identify a published, numbered Lambda version")
	}
	return nil
}

func validateAgentCoreEndpointARN(arn string) error {
	if !agentCoreEndpointARNPattern.MatchString(arn) {
		return errors.New("endpoint_arn must identify an AgentCore Runtime endpoint ending in /runtime-endpoint/<name>")
	}
	return nil
}

func validateInvocationRoleARN(arn string) error {
	if !invocationRoleARNPattern.MatchString(arn) {
		return errors.New("invocation_role_arn must be an IAM role ARN")
	}
	return nil
}

func validateExternalID(externalID string) error {
	if externalID == "" {
		return errors.New("external_id must match the External ID in the invocation role's trust policy")
	}
	return nil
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
	})
	if err != nil {
		response.Diagnostics.AddError("Create Temporal Worker Deployment Version", err.Error())
		return
	}
	if err := r.updateMetadata(ctx, plannedVersion, nil); err != nil {
		response.Diagnostics.AddError("Set Temporal Worker Deployment Version metadata", err.Error())
		plannedVersion.Metadata = nil
	}
	// Keep the created version in state so Terraform can clean it up if registration fails.
	response.Diagnostics.Append(response.State.Set(ctx, &plannedVersion)...)
	if !response.Diagnostics.HasError() && plannedVersion.WaitForTaskQueues.ValueBool() {
		if err := r.waitForTaskQueues(ctx, plannedVersion); err != nil {
			response.Diagnostics.AddError("Wait for Temporal Worker Task Queues", err.Error())
		}
	}
}

// waitForTaskQueues checks registration even after a serverless Worker scales to zero.
func (r *workerDeploymentVersionResource) waitForTaskQueues(ctx context.Context, version workerDeploymentVersionModel) error {
	pending := errors.New("no Task Queues registered")
	err := retryTransient(ctx, 5*time.Minute, 5*time.Second, func(err error) bool {
		return errors.Is(err, pending)
	}, func(ctx context.Context) error {
		info, err := r.describeVersion(ctx, version)
		if err != nil {
			return err
		}
		if len(info.GetTaskQueueInfos()) == 0 {
			return pending
		}
		return nil
	})
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, pending) {
		return fmt.Errorf("no Task Queue registered for %s:%s in Namespace %q within five minutes. Check the Worker logs, credentials, Deployment name, and Build ID",
			version.DeploymentName.ValueString(), version.BuildID.ValueString(), r.namespace)
	}
	return err
}

func (r *workerDeploymentVersionResource) createVersion(ctx context.Context, versionRequest *workflowservice.CreateWorkerDeploymentVersionRequest) error {
	scalingGroup := versionRequest.GetComputeConfig().GetScalingGroups()[defaultScalingGroup]
	return retryComputeAccessDenied(ctx, scalingGroup.GetProvider().GetType(), func(requestID string) error {
		versionRequest.RequestId = requestID
		_, err := r.workflowService.CreateWorkerDeploymentVersion(ctx, versionRequest)
		return err
	})
}

// retryComputeAccessDenied retries the access check while IAM grants propagate. Each attempt needs its own request ID,
// because Temporal returns the first result again for a repeated one.
func retryComputeAccessDenied(ctx context.Context, providerType string, call func(requestID string) error) error {
	const maxRetryDelay = 32 * time.Second
	retryBudget := 62 * time.Second
	if providerType == cloudRunProviderType {
		retryBudget = 3 * time.Minute
	}

	retryDelay := 2 * time.Second
	for {
		err := call(uuid.NewString())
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
	case lambdaProviderType, agentCoreProviderType:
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
	// Imported versions and older state have no local registration preference.
	if stateVersion.WaitForTaskQueues.IsNull() {
		stateVersion.WaitForTaskQueues = types.BoolValue(true)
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
	paths, err := scalingGroupUpdateMaskPaths(scalingGroup, currentGroup)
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
	if len(paths) != 0 {
		if err := r.updateComputeConfig(ctx, plannedVersion, scalingGroup, paths); err != nil {
			response.Diagnostics.AddError("Update Temporal scaling group", err.Error())
			return
		}
	}
	if plannedVersion.WaitForTaskQueues.ValueBool() && !stateVersion.WaitForTaskQueues.ValueBool() {
		if err := r.waitForTaskQueues(ctx, plannedVersion); err != nil {
			response.Diagnostics.AddError("Wait for Temporal Worker Task Queues", err.Error())
			return
		}
	}
	response.Diagnostics.Append(response.State.Set(ctx, &plannedVersion)...)
}

func (r *workerDeploymentVersionResource) updateComputeConfig(ctx context.Context, plannedVersion workerDeploymentVersionModel, scalingGroup *computepb.ComputeConfigScalingGroup, paths []string) error {
	updateRequest := &workflowservice.UpdateWorkerDeploymentVersionComputeConfigRequest{
		Namespace:         r.namespace,
		DeploymentVersion: plannedVersion.deploymentVersion(),
		ComputeConfigScalingGroups: map[string]*computepb.ComputeConfigScalingGroupUpdate{
			defaultScalingGroup: {
				ScalingGroup: scalingGroup,
				UpdateMask:   &fieldmaskpb.FieldMask{Paths: paths},
			},
		},
	}
	return retryComputeAccessDenied(ctx, scalingGroup.GetProvider().GetType(), func(requestID string) error {
		updateRequest.RequestId = requestID
		_, err := r.workflowService.UpdateWorkerDeploymentVersionComputeConfig(ctx, updateRequest)
		return err
	})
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

// toComputeScalingGroup validates and encodes the configured scaling group.
func (model workerDeploymentVersionModel) toComputeScalingGroup() (*computepb.ComputeConfigScalingGroup, error) {
	var err error
	switch {
	case model.CloudRun != nil && model.ScalingGroup == nil && model.AgentCore == nil:
		err = model.CloudRun.validate()
	case model.ScalingGroup != nil && model.AgentCore == nil && model.CloudRun == nil:
		err = errors.Join(validateLambdaARN(model.ScalingGroup.LambdaFunctionARN.ValueString()), model.ScalingGroup.validate())
	case model.AgentCore != nil && model.ScalingGroup == nil && model.CloudRun == nil:
		err = errors.Join(validateAgentCoreEndpointARN(model.AgentCore.EndpointARN.ValueString()), model.AgentCore.validate())
	default:
		err = errors.New("set " + scalingGroupRequirement)
	}
	if err != nil {
		return nil, err
	}
	return model.encodeScalingGroup()
}

// encodeScalingGroup encodes the scaling group without validating it, so it accepts settings made outside Terraform.
func (model workerDeploymentVersionModel) encodeScalingGroup() (*computepb.ComputeConfigScalingGroup, error) {
	switch {
	case model.CloudRun != nil:
		return model.CloudRun.encode()
	case model.ScalingGroup != nil:
		return model.ScalingGroup.encode(lambdaProviderType, awsProviderDetails{FunctionARN: model.ScalingGroup.LambdaFunctionARN.ValueString()})
	case model.AgentCore != nil:
		return model.AgentCore.encode(agentCoreProviderType, awsProviderDetails{EndpointARN: model.AgentCore.EndpointARN.ValueString()})
	default:
		return nil, errors.New("the version has no scaling group")
	}
}

func (model *workerDeploymentVersionModel) setComputeScalingGroup(group *computepb.ComputeConfigScalingGroup) error {
	model.ScalingGroup = nil
	model.CloudRun = nil
	model.AgentCore = nil
	if group == nil {
		return nil
	}
	switch group.GetProvider().GetType() {
	case cloudRunProviderType:
		cloudRun, err := cloudRunScalingGroupFromCompute(group)
		model.CloudRun = cloudRun
		return err
	case lambdaProviderType, agentCoreProviderType:
		return model.setAWSScalingGroup(group)
	default:
		return fmt.Errorf("unsupported compute provider %q", group.GetProvider().GetType())
	}
}

func scalingGroupUpdateMaskPaths(desiredGroup, currentGroup *computepb.ComputeConfigScalingGroup) ([]string, error) {
	if desiredGroup.GetProvider().GetType() != currentGroup.GetProvider().GetType() {
		return []string{"provider.type", "provider.details", "scaler.type", "scaler.details"}, nil
	}
	var current workerDeploymentVersionModel
	if err := current.setComputeScalingGroup(currentGroup); err != nil {
		return nil, err
	}
	normalizedCurrentGroup, err := current.encodeScalingGroup()
	if err != nil {
		return nil, err
	}
	var paths []string
	if !proto.Equal(desiredGroup.GetProvider().GetDetails(), normalizedCurrentGroup.GetProvider().GetDetails()) {
		paths = append(paths, "provider.details")
	}
	if !proto.Equal(desiredGroup.GetScaler().GetDetails(), normalizedCurrentGroup.GetScaler().GetDetails()) {
		if currentGroup.GetScaler().GetType() == "" {
			paths = append(paths, "scaler.type")
		}
		paths = append(paths, "scaler.details")
	}
	return paths, nil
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

func (model awsInvocationSettings) validate() error {
	if model.ScaleUpBacklogThreshold.ValueInt64() < 0 || model.ScaleUpCooloffMillis.ValueInt64() < 0 {
		return errors.New("scale_up_backlog_threshold and scale_up_cooloff_ms must be non-negative")
	}
	return errors.Join(validateInvocationRoleARN(model.InvocationRoleARN.ValueString()), validateExternalID(model.ExternalID.ValueString()))
}

func (model awsInvocationSettings) encode(providerType string, providerDetails awsProviderDetails) (*computepb.ComputeConfigScalingGroup, error) {
	providerDetails.InvocationRoleARN = model.InvocationRoleARN.ValueString()
	providerDetails.ExternalID = model.ExternalID.ValueString()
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
	var scalerDetails *commonpb.Payload
	if len(scaler) != 0 {
		scalerDetails, err = converter.GetDefaultDataConverter().ToPayload(scaler)
		if err != nil {
			return nil, err
		}
	}
	return &computepb.ComputeConfigScalingGroup{
		Provider: &computepb.ComputeProvider{Type: providerType, Details: details},
		Scaler:   &computepb.ComputeScaler{Type: noSyncScalerType, Details: scalerDetails},
	}, nil
}

func (model *workerDeploymentVersionModel) setAWSScalingGroup(group *computepb.ComputeConfigScalingGroup) error {
	provider := group.GetProvider()
	scaler := group.GetScaler()
	// Temporal uses the no-sync scaler for AWS when the type is omitted.
	if provider.GetDetails() == nil || (scaler.GetType() != noSyncScalerType && scaler.GetType() != "") ||
		len(group.GetTaskQueueTypes()) != 0 || provider.GetNexusEndpoint() != "" {
		return fmt.Errorf("expected the default AWS scaling group with the no-sync scaler and no Task Queue type filter")
	}
	var details awsProviderDetails
	if err := converter.GetDefaultDataConverter().FromPayload(provider.GetDetails(), &details); err != nil {
		return fmt.Errorf("decode AWS compute configuration: %w", err)
	}
	if details.InvocationRoleARN == "" || details.ExternalID == "" {
		return fmt.Errorf("the scaling group Temporal returned is missing the invocation role ARN or External ID")
	}
	settings := awsInvocationSettings{
		InvocationRoleARN: types.StringValue(details.InvocationRoleARN),
		ExternalID:        types.StringValue(details.ExternalID),
	}
	if err := settings.readScaler(scaler); err != nil {
		return err
	}
	if provider.GetType() == agentCoreProviderType {
		if details.EndpointARN == "" {
			return fmt.Errorf("missing AgentCore Runtime endpoint ARN")
		}
		model.AgentCore = &agentCoreScalingGroupModel{EndpointARN: types.StringValue(details.EndpointARN), awsInvocationSettings: settings}
	} else {
		if details.FunctionARN == "" {
			return fmt.Errorf("missing Lambda function ARN")
		}
		model.ScalingGroup = &lambdaScalingGroupModel{LambdaFunctionARN: types.StringValue(details.FunctionARN), awsInvocationSettings: settings}
	}
	return nil
}

func (model *awsInvocationSettings) readScaler(scaler *computepb.ComputeScaler) error {
	if scaler.GetDetails() == nil {
		return nil
	}
	// Temporal accepts integers as JSON numbers or strings. json.Number decodes both.
	var settings map[string]json.Number
	if err := converter.GetDefaultDataConverter().FromPayload(scaler.GetDetails(), &settings); err != nil {
		return fmt.Errorf("decode scaler settings: %w", err)
	}
	for name, number := range settings {
		value, err := number.Int64()
		if err != nil {
			return fmt.Errorf("decode scaler setting %q: %w", name, err)
		}
		switch name {
		case "scale_up_backlog_threshold":
			model.ScaleUpBacklogThreshold = types.Int64Value(value)
		case "scale_up_cooloff_ms":
			model.ScaleUpCooloffMillis = types.Int64Value(value)
		default:
			return fmt.Errorf("scaler setting %q is not supported", name)
		}
	}
	return nil
}
