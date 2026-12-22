package provider

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/types"
	commonpb "go.temporal.io/api/common/v1"
	computepb "go.temporal.io/api/compute/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
)

const (
	cloudRunProviderType = "gcp-cloud-run"
	rateBasedScalerType  = "rate-based"
)

type cloudRunScalingGroupModel struct {
	ProjectID                types.String  `tfsdk:"project_id"`
	Region                   types.String  `tfsdk:"region"`
	WorkerPool               types.String  `tfsdk:"worker_pool"`
	InvokerServiceAccount    types.String  `tfsdk:"invoker_service_account"`
	MinInstances             types.Int64   `tfsdk:"min_instances"`
	MaxInstances             types.Int64   `tfsdk:"max_instances"`
	InitialInstances         types.Int64   `tfsdk:"initial_instances"`
	UtilizationTarget        types.Float64 `tfsdk:"utilization_target"`
	ScaleDownStabilizationMS types.Int64   `tfsdk:"scale_down_stabilization_ms"`
	ScaleUpCooldownMS        types.Int64   `tfsdk:"scale_up_cooldown_ms"`
	ScaleDownCooldownMS      types.Int64   `tfsdk:"scale_down_cooldown_ms"`
	MetricsPollIntervalMS    types.Int64   `tfsdk:"metrics_poll_interval_ms"`
}

type cloudRunProviderDetails struct {
	ProjectID      string `json:"project"`
	Region         string `json:"region"`
	WorkerPool     string `json:"worker_pool"`
	ServiceAccount string `json:"service_account"`
}

func cloudRunScalingGroupSchema() schema.SingleNestedAttribute {
	return schema.SingleNestedAttribute{
		Optional:    true,
		Description: "The default Temporal scaling group for a Google Cloud Run Worker Pool. Set either cloud_run or scaling_group.",
		Attributes: map[string]schema.Attribute{
			"project_id": schema.StringAttribute{
				Required: true, Description: "Google Cloud project ID that hosts the Worker Pool.",
			},
			"region": schema.StringAttribute{
				Required: true, Description: "Google Cloud region where the Worker Pool runs, such as us-central1.",
			},
			"worker_pool": schema.StringAttribute{
				Required: true, Description: "Name of the Cloud Run Worker Pool dedicated to this Worker Deployment Version.",
			},
			"invoker_service_account": schema.StringAttribute{
				Required: true, Description: "Email of the Google service account Temporal impersonates to read and resize the Worker Pool.",
			},
			"min_instances": schema.Int64Attribute{
				Optional: true, Description: "Fewest instances Temporal keeps in the Worker Pool. Defaults to 0, allowing scale-to-zero.",
			},
			"max_instances": schema.Int64Attribute{
				Optional: true, Description: "Most instances Temporal scales the Worker Pool to. Defaults to 30.",
			},
			"initial_instances": schema.Int64Attribute{
				Optional: true, Description: "Initial Worker Pool instance count used by Temporal's scaler. Defaults to 0.",
			},
			"utilization_target": schema.Float64Attribute{
				Optional: true, Description: "Fraction of Worker capacity Temporal aims to use, greater than 0 and at most 1. Defaults to 0.8.",
			},
			"scale_down_stabilization_ms": schema.Int64Attribute{
				Optional: true, Description: "Milliseconds Temporal waits after the last task that had no available Worker before scaling down. Defaults to 90000.",
			},
			"scale_up_cooldown_ms": schema.Int64Attribute{
				Optional: true, Description: "Minimum milliseconds between Temporal scale-up actions. Omit to use Temporal's default.",
			},
			"scale_down_cooldown_ms": schema.Int64Attribute{
				Optional: true, Description: "Minimum milliseconds between Temporal scale-down actions. Omit to use Temporal's default.",
			},
			"metrics_poll_interval_ms": schema.Int64Attribute{
				Optional: true, Description: "Milliseconds between Task Queue metrics checks by Temporal's scaler. Omit to use Temporal's default.",
			},
		},
	}
}

func (model *cloudRunScalingGroupModel) scalerIntegerFields() map[string]*types.Int64 {
	return map[string]*types.Int64{
		"min_count":                &model.MinInstances,
		"max_count":                &model.MaxInstances,
		"initial_count":            &model.InitialInstances,
		"no_sync_quiet_ms":         &model.ScaleDownStabilizationMS,
		"scale_up_cooldown_ms":     &model.ScaleUpCooldownMS,
		"scale_down_cooldown_ms":   &model.ScaleDownCooldownMS,
		"metrics_poll_interval_ms": &model.MetricsPollIntervalMS,
	}
}

func (model *cloudRunScalingGroupModel) toComputeScalingGroup() (*computepb.ComputeConfigScalingGroup, error) {
	details := cloudRunProviderDetails{
		ProjectID:      model.ProjectID.ValueString(),
		Region:         model.Region.ValueString(),
		WorkerPool:     model.WorkerPool.ValueString(),
		ServiceAccount: model.InvokerServiceAccount.ValueString(),
	}
	if strings.TrimSpace(details.ProjectID) == "" || strings.TrimSpace(details.Region) == "" ||
		strings.TrimSpace(details.WorkerPool) == "" || strings.TrimSpace(details.ServiceAccount) == "" {
		return nil, fmt.Errorf("cloud_run requires project_id, region, worker_pool, and invoker_service_account")
	}
	providerPayload, err := converter.GetDefaultDataConverter().ToPayload(details)
	if err != nil {
		return nil, fmt.Errorf("encode Cloud Run provider settings: %w", err)
	}
	scalerPayload, err := model.scalerPayload()
	if err != nil {
		return nil, err
	}
	return &computepb.ComputeConfigScalingGroup{
		Provider: &computepb.ComputeProvider{Type: cloudRunProviderType, Details: providerPayload},
		Scaler:   &computepb.ComputeScaler{Type: rateBasedScalerType, Details: scalerPayload},
	}, nil
}

func (model *cloudRunScalingGroupModel) scalerPayload() (*commonpb.Payload, error) {
	details := make(map[string]any)
	for key, value := range model.scalerIntegerFields() {
		if !value.IsNull() {
			if value.ValueInt64() < 0 {
				return nil, fmt.Errorf("scaler setting %q must be non-negative", key)
			}
			details[key] = value.ValueInt64()
		}
	}
	if !model.MaxInstances.IsNull() && model.MaxInstances.ValueInt64() < 1 {
		return nil, fmt.Errorf("cloud_run.max_instances must be at least 1")
	}
	if !model.UtilizationTarget.IsNull() {
		target := model.UtilizationTarget.ValueFloat64()
		if math.IsNaN(target) || target <= 0 || target > 1 {
			return nil, fmt.Errorf("cloud_run.utilization_target must be greater than 0 and at most 1")
		}
		details["utilization_target"] = target
	}

	if len(details) == 0 {
		return nil, nil
	}
	return converter.GetDefaultDataConverter().ToPayload(details)
}

func cloudRunScalingGroupFromCompute(group *computepb.ComputeConfigScalingGroup) (*cloudRunScalingGroupModel, error) {
	provider := group.GetProvider()
	scaler := group.GetScaler()
	if provider.GetDetails() == nil || scaler.GetType() != rateBasedScalerType ||
		len(group.GetTaskQueueTypes()) != 0 || provider.GetNexusEndpoint() != "" {
		return nil, fmt.Errorf("expected the default Cloud Run scaling group with the rate-based scaler and no Task Queue type filter")
	}

	var details cloudRunProviderDetails
	if err := converter.GetDefaultDataConverter().FromPayload(provider.GetDetails(), &details); err != nil {
		return nil, fmt.Errorf("decode Cloud Run compute configuration: %w", err)
	}
	if details.ProjectID == "" || details.Region == "" || details.WorkerPool == "" || details.ServiceAccount == "" {
		return nil, fmt.Errorf("the scaling group Temporal returned is missing the Cloud Run project, region, Worker Pool name, or invoker service account")
	}

	model := &cloudRunScalingGroupModel{
		ProjectID:             types.StringValue(details.ProjectID),
		Region:                types.StringValue(details.Region),
		WorkerPool:            types.StringValue(details.WorkerPool),
		InvokerServiceAccount: types.StringValue(details.ServiceAccount),
	}
	if scaler.GetDetails() == nil {
		return model, nil
	}

	var settings map[string]json.RawMessage
	if err := converter.GetDefaultDataConverter().FromPayload(scaler.GetDetails(), &settings); err != nil {
		return nil, fmt.Errorf("decode Cloud Run scaler settings: %w", err)
	}
	integerFields := model.scalerIntegerFields()
	for key, value := range settings {
		switch {
		case key == "utilization_target":
			var utilizationTarget float64
			if err := json.Unmarshal(value, &utilizationTarget); err != nil {
				return nil, fmt.Errorf("decode Cloud Run utilization target: %w", err)
			}
			model.UtilizationTarget = types.Float64Value(utilizationTarget)
		case integerFields[key] != nil:
			var integerValue int64
			if err := json.Unmarshal(value, &integerValue); err != nil {
				return nil, fmt.Errorf("decode Cloud Run scaler setting %q: %w", key, err)
			}
			*integerFields[key] = types.Int64Value(integerValue)
		default:
			return nil, fmt.Errorf("scaler setting %q is not supported", key)
		}
	}
	return model, nil
}

func cloudRunUpdateMaskPaths(desiredGroup, currentGroup *computepb.ComputeConfigScalingGroup) ([]string, error) {
	currentModel, err := cloudRunScalingGroupFromCompute(currentGroup)
	if err != nil {
		return nil, err
	}
	normalizedCurrentGroup, err := currentModel.toComputeScalingGroup()
	if err != nil {
		return nil, err
	}
	var paths []string
	if !proto.Equal(desiredGroup.GetProvider().GetDetails(), normalizedCurrentGroup.GetProvider().GetDetails()) {
		paths = append(paths, "provider.details")
	}
	if !proto.Equal(desiredGroup.GetScaler().GetDetails(), normalizedCurrentGroup.GetScaler().GetDetails()) {
		paths = append(paths, "scaler.details")
	}
	return paths, nil
}
