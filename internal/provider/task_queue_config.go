package provider

import (
	"context"
	"fmt"
	"strings"

	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/tfsdk"
	"github.com/hashicorp/terraform-plugin-framework/types"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
)

const taskQueueConfigReason = "Managed by Terraform"

var (
	_ resource.ResourceWithConfigure      = &taskQueueConfigResource{}
	_ resource.ResourceWithValidateConfig = &taskQueueConfigResource{}
	_ resource.ResourceWithImportState    = &taskQueueConfigResource{}
)

type taskQueueConfigResource struct {
	workflowServiceConnection
}

type taskQueueConfigModel struct {
	TaskQueue               types.String             `tfsdk:"task_queue"`
	TaskQueueType           types.String             `tfsdk:"task_queue_type"`
	QueueRateLimit          types.Float64            `tfsdk:"queue_rate_limit"`
	FairnessKeyRateLimit    types.Float64            `tfsdk:"fairness_key_rate_limit"`
	FairnessWeightOverrides map[string]types.Float64 `tfsdk:"fairness_weight_overrides"`
}

func (*taskQueueConfigResource) Metadata(_ context.Context, request resource.MetadataRequest, response *resource.MetadataResponse) {
	response.TypeName = request.ProviderTypeName + "_task_queue_config"
}

func (*taskQueueConfigResource) Schema(_ context.Context, _ resource.SchemaRequest, response *resource.SchemaResponse) {
	response.Schema = schema.Schema{
		Description: "Rate limits and fairness weights for one type of a Task Queue. Use one resource per Task Queue and type. " +
			"It manages every setting, so an omitted one is removed from the Task Queue. Destroying the resource removes them all. If the Task Queue already has settings, import it first.",
		Attributes: map[string]schema.Attribute{
			"task_queue": schema.StringAttribute{
				Required: true, Description: "Name of the Task Queue.",
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"task_queue_type": schema.StringAttribute{
				Required: true, Description: "Type of tasks the settings apply to. One of Activity, Workflow, or Nexus. Workflow accepts only fairness_weight_overrides.",
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"queue_rate_limit": schema.Float64Attribute{
				Optional: true, Description: "Maximum tasks per second for the whole Task Queue. Overrides the limit set by Workers. Set to 0 to stop dispatching tasks.",
			},
			"fairness_key_rate_limit": schema.Float64Attribute{
				Optional: true, Description: "Default maximum tasks per second for each fairness key, scaled by the key's weight.",
			},
			"fairness_weight_overrides": schema.MapAttribute{
				Optional: true, ElementType: types.Float64Type, Description: "Weight for each fairness key, greater than zero. Overrides the weight set on the task.",
			},
		},
	}
}

func (*taskQueueConfigResource) ValidateConfig(ctx context.Context, request resource.ValidateConfigRequest, response *resource.ValidateConfigResponse) {
	var taskQueueType types.String
	var queueRateLimit, fairnessKeyRateLimit types.Float64
	response.Diagnostics.Append(request.Config.GetAttribute(ctx, path.Root("task_queue_type"), &taskQueueType)...)
	response.Diagnostics.Append(request.Config.GetAttribute(ctx, path.Root("queue_rate_limit"), &queueRateLimit)...)
	response.Diagnostics.Append(request.Config.GetAttribute(ctx, path.Root("fairness_key_rate_limit"), &fairnessKeyRateLimit)...)
	if response.Diagnostics.HasError() {
		return
	}
	response.Diagnostics.Append(validateFairnessWeights(ctx, request.Config)...)
	if queueRateLimit.ValueFloat64() < 0 {
		response.Diagnostics.AddAttributeError(path.Root("queue_rate_limit"), "Invalid rate limit", "Set queue_rate_limit to zero or more.")
	}
	if fairnessKeyRateLimit.ValueFloat64() < 0 {
		response.Diagnostics.AddAttributeError(path.Root("fairness_key_rate_limit"), "Invalid rate limit", "Set fairness_key_rate_limit to zero or more.")
	}
	if taskQueueType.IsUnknown() {
		return
	}
	parsedType, err := parseTaskQueueType(taskQueueType.ValueString())
	if err != nil {
		response.Diagnostics.AddAttributeError(path.Root("task_queue_type"), "Invalid Task Queue type", err.Error())
		return
	}
	if parsedType == enumspb.TASK_QUEUE_TYPE_WORKFLOW && (isConfigured(queueRateLimit) || isConfigured(fairnessKeyRateLimit)) {
		response.Diagnostics.AddError("Unsupported rate limit", "Temporal doesn't allow rate limits on Workflow Task Queues. Set only fairness_weight_overrides.")
	}
}

func validateFairnessWeights(ctx context.Context, config tfsdk.Config) diag.Diagnostics {
	const maxKeyLength = 64
	attributePath := path.Root("fairness_weight_overrides")
	var weights types.Map
	diagnostics := config.GetAttribute(ctx, attributePath, &weights)
	for key, element := range weights.Elements() {
		if key == "" || len(key) > maxKeyLength {
			diagnostics.AddAttributeError(attributePath.AtMapKey(key), "Invalid fairness key", fmt.Sprintf("Use a key from 1 to %d bytes long.", maxKeyLength))
		}
		weight, ok := element.(types.Float64)
		if ok && !weight.IsUnknown() && float32(weight.ValueFloat64()) <= 0 {
			diagnostics.AddAttributeError(attributePath.AtMapKey(key), "Invalid fairness weight", "Set a weight greater than zero.")
		}
	}
	return diagnostics
}

func isConfigured(value types.Float64) bool {
	return !value.IsNull() && !value.IsUnknown()
}

func (r *taskQueueConfigResource) Create(ctx context.Context, request resource.CreateRequest, response *resource.CreateResponse) {
	var plannedConfig taskQueueConfigModel
	response.Diagnostics.Append(request.Plan.Get(ctx, &plannedConfig)...)
	if response.Diagnostics.HasError() {
		return
	}
	existingConfig, err := r.describeConfig(ctx, plannedConfig)
	if err != nil {
		response.Diagnostics.AddError("Read Temporal Task Queue configuration", err.Error())
		return
	}
	if existingConfig.GetQueueRateLimit().GetRateLimit() != nil || existingConfig.GetFairnessKeysRateLimitDefault().GetRateLimit() != nil ||
		len(existingConfig.GetFairnessWeightOverrides()) > 0 {
		response.Diagnostics.AddError("Temporal Task Queue is already configured", fmt.Sprintf(
			"Import %s/%s to manage its settings with Terraform.", plannedConfig.TaskQueueType.ValueString(), plannedConfig.TaskQueue.ValueString()))
		return
	}
	if err := r.updateConfig(ctx, plannedConfig, existingConfig); err != nil {
		response.Diagnostics.AddError("Configure Temporal Task Queue", err.Error())
		return
	}
	response.Diagnostics.Append(response.State.Set(ctx, &plannedConfig)...)
}

func (r *taskQueueConfigResource) Read(ctx context.Context, request resource.ReadRequest, response *resource.ReadResponse) {
	var stateConfig taskQueueConfigModel
	response.Diagnostics.Append(request.State.Get(ctx, &stateConfig)...)
	if response.Diagnostics.HasError() {
		return
	}
	config, err := r.describeConfig(ctx, stateConfig)
	if err != nil {
		response.Diagnostics.AddError("Read Temporal Task Queue configuration", err.Error())
		return
	}
	stateConfig.QueueRateLimit = refreshRateLimit(stateConfig.QueueRateLimit, config.GetQueueRateLimit())
	stateConfig.FairnessKeyRateLimit = refreshRateLimit(stateConfig.FairnessKeyRateLimit, config.GetFairnessKeysRateLimitDefault())
	stateConfig.FairnessWeightOverrides = refreshFairnessWeights(stateConfig.FairnessWeightOverrides, config.GetFairnessWeightOverrides())
	response.Diagnostics.Append(response.State.Set(ctx, &stateConfig)...)
}

func (r *taskQueueConfigResource) Update(ctx context.Context, request resource.UpdateRequest, response *resource.UpdateResponse) {
	var plannedConfig taskQueueConfigModel
	response.Diagnostics.Append(request.Plan.Get(ctx, &plannedConfig)...)
	if response.Diagnostics.HasError() {
		return
	}
	if err := r.applyConfig(ctx, plannedConfig); err != nil {
		response.Diagnostics.AddError("Configure Temporal Task Queue", err.Error())
		return
	}
	response.Diagnostics.Append(response.State.Set(ctx, &plannedConfig)...)
}

func (r *taskQueueConfigResource) Delete(ctx context.Context, request resource.DeleteRequest, response *resource.DeleteResponse) {
	var stateConfig taskQueueConfigModel
	response.Diagnostics.Append(request.State.Get(ctx, &stateConfig)...)
	if response.Diagnostics.HasError() {
		return
	}
	err := r.applyConfig(ctx, taskQueueConfigModel{
		TaskQueue:     stateConfig.TaskQueue,
		TaskQueueType: stateConfig.TaskQueueType,
	})
	if err != nil {
		response.Diagnostics.AddError("Clear Temporal Task Queue configuration", err.Error())
	}
}

func (*taskQueueConfigResource) ImportState(ctx context.Context, request resource.ImportStateRequest, response *resource.ImportStateResponse) {
	// Task Queue names can contain slashes, so the type comes first.
	typeName, taskQueue, found := strings.Cut(request.ID, "/")
	if _, err := parseTaskQueueType(typeName); !found || err != nil || taskQueue == "" {
		response.Diagnostics.AddError("Invalid import ID", "Use task_queue_type/task_queue, such as Activity/billing.")
		return
	}
	response.Diagnostics.Append(response.State.SetAttribute(ctx, path.Root("task_queue"), taskQueue)...)
	response.Diagnostics.Append(response.State.SetAttribute(ctx, path.Root("task_queue_type"), typeName)...)
}

// applyConfig makes the Task Queue's settings match the model and removes the ones the model omits.
func (r *taskQueueConfigResource) applyConfig(ctx context.Context, model taskQueueConfigModel) error {
	currentConfig, err := r.describeConfig(ctx, model)
	if err != nil {
		return err
	}
	return r.updateConfig(ctx, model, currentConfig)
}

// updateConfig sends the differences from the given configuration, so Create removes nothing it hasn't checked.
func (r *taskQueueConfigResource) updateConfig(ctx context.Context, model taskQueueConfigModel, currentConfig *taskqueuepb.TaskQueueConfig) error {
	updateRequest, err := model.toUpdateRequest(currentConfig)
	if err != nil || updateRequest == nil {
		return err
	}
	updateRequest.Namespace = r.namespace
	_, err = r.workflowService.UpdateTaskQueueConfig(ctx, updateRequest)
	// Temporal counts added and removed weights together against its limit, so a large replacement needs two requests.
	if err != nil && strings.Contains(err.Error(), "too many fairness weight overrides in request") &&
		len(updateRequest.SetFairnessWeightOverrides) > 0 && len(updateRequest.UnsetFairnessWeightOverrides) > 0 {
		_, err = r.workflowService.UpdateTaskQueueConfig(ctx, &workflowservice.UpdateTaskQueueConfigRequest{
			Namespace:                    r.namespace,
			TaskQueue:                    updateRequest.TaskQueue,
			TaskQueueType:                updateRequest.TaskQueueType,
			UnsetFairnessWeightOverrides: updateRequest.UnsetFairnessWeightOverrides,
		})
		if err != nil {
			return err
		}
		updateRequest.UnsetFairnessWeightOverrides = nil
		_, err = r.workflowService.UpdateTaskQueueConfig(ctx, updateRequest)
	}
	return err
}

func (r *taskQueueConfigResource) describeConfig(ctx context.Context, model taskQueueConfigModel) (*taskqueuepb.TaskQueueConfig, error) {
	taskQueueType, err := parseTaskQueueType(model.TaskQueueType.ValueString())
	if err != nil {
		return nil, err
	}
	response, err := r.workflowService.DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{
		Namespace:     r.namespace,
		TaskQueue:     &taskqueuepb.TaskQueue{Name: model.TaskQueue.ValueString(), Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		TaskQueueType: taskQueueType,
		ReportConfig:  true,
	})
	if err != nil {
		return nil, err
	}
	return response.GetConfig(), nil
}

// toUpdateRequest returns only the settings that differ from the current ones, or nil when they all match.
func (model taskQueueConfigModel) toUpdateRequest(current *taskqueuepb.TaskQueueConfig) (*workflowservice.UpdateTaskQueueConfigRequest, error) {
	taskQueueType, err := parseTaskQueueType(model.TaskQueueType.ValueString())
	if err != nil {
		return nil, err
	}
	request := &workflowservice.UpdateTaskQueueConfigRequest{
		TaskQueue:                         model.TaskQueue.ValueString(),
		TaskQueueType:                     taskQueueType,
		UpdateQueueRateLimit:              rateLimitUpdate(model.QueueRateLimit, current.GetQueueRateLimit()),
		UpdateFairnessKeyRateLimitDefault: rateLimitUpdate(model.FairnessKeyRateLimit, current.GetFairnessKeysRateLimitDefault()),
		SetFairnessWeightOverrides:        make(map[string]float32),
	}
	for key, weight := range model.FairnessWeightOverrides {
		if weight.IsNull() {
			return nil, fmt.Errorf("fairness_weight_overrides[%q] must be a number", key)
		}
		currentWeight, exists := current.GetFairnessWeightOverrides()[key]
		if plannedWeight := float32(weight.ValueFloat64()); !exists || plannedWeight != currentWeight {
			request.SetFairnessWeightOverrides[key] = plannedWeight
		}
	}
	for key := range current.GetFairnessWeightOverrides() {
		if _, planned := model.FairnessWeightOverrides[key]; !planned {
			request.UnsetFairnessWeightOverrides = append(request.UnsetFairnessWeightOverrides, key)
		}
	}
	if request.UpdateQueueRateLimit == nil && request.UpdateFairnessKeyRateLimitDefault == nil &&
		len(request.SetFairnessWeightOverrides) == 0 && len(request.UnsetFairnessWeightOverrides) == 0 {
		return nil, nil
	}
	return request, nil
}

func rateLimitUpdate(planned types.Float64, current *taskqueuepb.RateLimitConfig) *workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate {
	currentLimit := current.GetRateLimit()
	if planned.IsNull() {
		if currentLimit == nil {
			return nil
		}
		return &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{Reason: taskQueueConfigReason}
	}
	requestsPerSecond := float32(planned.ValueFloat64())
	if currentLimit != nil && currentLimit.GetRequestsPerSecond() == requestsPerSecond {
		return nil
	}
	return &workflowservice.UpdateTaskQueueConfigRequest_RateLimitUpdate{
		RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: requestsPerSecond},
		Reason:    taskQueueConfigReason,
	}
}

func refreshRateLimit(previous types.Float64, actual *taskqueuepb.RateLimitConfig) types.Float64 {
	if actual.GetRateLimit() == nil {
		return types.Float64Null()
	}
	return refreshFloat32(previous, actual.GetRateLimit().GetRequestsPerSecond())
}

func refreshFairnessWeights(previous map[string]types.Float64, actual map[string]float32) map[string]types.Float64 {
	if previous == nil && len(actual) == 0 {
		return nil
	}
	weights := make(map[string]types.Float64, len(actual))
	for key, weight := range actual {
		previousWeight, exists := previous[key]
		if !exists {
			previousWeight = types.Float64Null()
		}
		weights[key] = refreshFloat32(previousWeight, weight)
	}
	return weights
}

func parseTaskQueueType(name string) (enumspb.TaskQueueType, error) {
	for _, taskQueueType := range []enumspb.TaskQueueType{
		enumspb.TASK_QUEUE_TYPE_ACTIVITY, enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_NEXUS,
	} {
		if taskQueueType.String() == name {
			return taskQueueType, nil
		}
	}
	return enumspb.TASK_QUEUE_TYPE_UNSPECIFIED, fmt.Errorf("task_queue_type must be one of Activity, Workflow, or Nexus")
}
