package provider

import (
	"bytes"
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
		switch string(payload.GetMetadata()[converter.MetadataEncoding]) {
		case converter.MetadataEncodingJSON:
			if !json.Valid(payload.GetData()) {
				return jsontypes.NewNormalizedNull(), fmt.Errorf("argument %d of the Workflow contains invalid JSON", index+1)
			}
			decoder := json.NewDecoder(bytes.NewReader(payload.GetData()))
			decoder.UseNumber()
			var decodedArgument any
			if err := decoder.Decode(&decodedArgument); err != nil {
				return jsontypes.NewNormalizedNull(), fmt.Errorf("could not decode Workflow argument %d", index+1)
			}
			decodedArguments = append(decodedArguments, decodedArgument)
		case converter.MetadataEncodingNil:
			decodedArguments = append(decodedArguments, nil)
		default:
			return jsontypes.NewNormalizedNull(), fmt.Errorf("argument %d of the Workflow uses an unsupported payload encoding", index+1)
		}
	}
	encodedArguments, err := json.Marshal(decodedArguments)
	if err != nil {
		return jsontypes.NewNormalizedNull(), fmt.Errorf("could not restore Workflow arguments as JSON: %w", err)
	}
	return jsontypes.NewNormalizedValue(string(encodedArguments)), nil
}
