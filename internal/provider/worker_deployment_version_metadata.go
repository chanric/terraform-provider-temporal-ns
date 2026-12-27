package provider

import (
	"context"
	"fmt"

	"github.com/hashicorp/terraform-plugin-framework/types"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
)

// updateMetadata writes the planned entries and removes the previous ones that are no longer planned.
func (r *workerDeploymentVersionResource) updateMetadata(ctx context.Context, planned workerDeploymentVersionModel, previous map[string]types.String) error {
	upsertEntries := make(map[string]*commonpb.Payload)
	for key, value := range planned.Metadata {
		if value.IsNull() {
			return fmt.Errorf("metadata[%q] must be a string", key)
		}
		if previousValue, exists := previous[key]; exists && previousValue.Equal(value) {
			continue
		}
		payload, err := converter.GetDefaultDataConverter().ToPayload(value.ValueString())
		if err != nil {
			return err
		}
		upsertEntries[key] = payload
	}
	var removeEntries []string
	for key := range previous {
		if _, keep := planned.Metadata[key]; !keep {
			removeEntries = append(removeEntries, key)
		}
	}
	if len(upsertEntries) == 0 && len(removeEntries) == 0 {
		return nil
	}
	_, err := r.workflowService.UpdateWorkerDeploymentVersionMetadata(ctx, &workflowservice.UpdateWorkerDeploymentVersionMetadataRequest{
		Namespace:         r.namespace,
		DeploymentVersion: planned.deploymentVersion(),
		UpsertEntries:     upsertEntries,
		RemoveEntries:     removeEntries,
	})
	return err
}

// refreshVersionMetadata reads the entries Terraform manages and drops the ones that are gone.
func refreshVersionMetadata(previous map[string]types.String, actual *deploymentpb.VersionMetadata) map[string]types.String {
	if previous == nil {
		return nil
	}
	metadata := make(map[string]types.String, len(previous))
	for key := range previous {
		payload, exists := actual.GetEntries()[key]
		if !exists {
			continue
		}
		var text string
		if err := converter.GetDefaultDataConverter().FromPayload(payload, &text); err != nil {
			// Show a value that isn't text as drift so the next apply restores the configured text.
			metadata[key] = types.StringNull()
			continue
		}
		metadata[key] = types.StringValue(text)
	}
	return metadata
}
