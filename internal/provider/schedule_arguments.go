package provider

import (
	"encoding/json"
	"fmt"

	"github.com/hashicorp/terraform-plugin-framework-jsontypes/jsontypes"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
)

func (model scheduleModel) workflowAction() (*client.ScheduleWorkflowAction, error) {
	workflowAction := &client.ScheduleWorkflowAction{
		ID:        model.WorkflowID.ValueString(),
		Workflow:  model.WorkflowType.ValueString(),
		TaskQueue: model.TaskQueue.ValueString(),
	}
	if err := model.setWorkflowOptions(workflowAction); err != nil {
		return nil, err
	}
	if model.WorkflowArgsJSON.IsNull() {
		return workflowAction, nil
	}

	var rawArguments []json.RawMessage
	if err := json.Unmarshal([]byte(model.WorkflowArgsJSON.ValueString()), &rawArguments); err != nil || rawArguments == nil {
		return nil, fmt.Errorf("workflow_args_json must be a JSON array")
	}
	jsonConverter := converter.NewJSONPayloadConverter()
	for index, rawArgument := range rawArguments {
		payload, err := jsonConverter.ToPayload(rawArgument)
		if err != nil {
			return nil, fmt.Errorf("could not encode Workflow argument %d as JSON", index+1)
		}
		workflowAction.Args = append(workflowAction.Args, payload)
	}
	return workflowAction, nil
}

func workflowArgsFromPayloads(arguments []any) (jsontypes.Normalized, error) {
	decodedArguments := make([]any, 0, len(arguments))
	for index, argument := range arguments {
		payload, ok := argument.(*commonpb.Payload)
		if !ok || payload == nil {
			return jsontypes.NewNormalizedNull(), fmt.Errorf("argument %d of the Workflow did not contain a Temporal payload", index+1)
		}
		decodedArgument, err := decodeJSONPayload(payload)
		if err != nil {
			return jsontypes.NewNormalizedNull(), fmt.Errorf("argument %d of the Workflow: %w", index+1, err)
		}
		decodedArguments = append(decodedArguments, decodedArgument)
	}
	encodedArguments, err := json.Marshal(decodedArguments)
	if err != nil {
		return jsontypes.NewNormalizedNull(), fmt.Errorf("could not restore Workflow arguments as JSON: %w", err)
	}
	return jsontypes.NewNormalizedValue(string(encodedArguments)), nil
}
