package provider

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/hashicorp/terraform-plugin-framework-jsontypes/jsontypes"
	"github.com/hashicorp/terraform-plugin-framework/attr"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/types"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
)

const (
	defaultRetryInitialInterval    = time.Second
	defaultRetryBackoffCoefficient = 2.0
	defaultRetryMaximumMultiplier  = 100
)

type workflowRetryPolicyModel struct {
	InitialInterval        types.String  `tfsdk:"initial_interval"`
	BackoffCoefficient     types.Float64 `tfsdk:"backoff_coefficient"`
	MaximumInterval        types.String  `tfsdk:"maximum_interval"`
	MaximumAttempts        types.Int64   `tfsdk:"maximum_attempts"`
	NonRetryableErrorTypes types.List    `tfsdk:"non_retryable_error_types"`
}

func workflowRetryPolicySchema() schema.SingleNestedAttribute {
	return schema.SingleNestedAttribute{
		Optional:    true,
		Description: "Retry policy for Workflows the Schedule starts. Omit it to leave failed Workflows failed. Omitted fields use Temporal's defaults.",
		Attributes: map[string]schema.Attribute{
			"initial_interval":    schema.StringAttribute{Optional: true, Description: "Wait before the first retry, as a duration such as 10s. Defaults to 1s."},
			"backoff_coefficient": schema.Float64Attribute{Optional: true, Description: "Multiplier for the wait after each retry. At least 1. Defaults to 2."},
			"maximum_interval":    schema.StringAttribute{Optional: true, Description: "Longest wait between retries, as a duration such as 10m. Defaults to 100 times initial_interval."},
			"maximum_attempts":    schema.Int64Attribute{Optional: true, Description: "Maximum number of attempts, including the first. Defaults to unlimited."},
			"non_retryable_error_types": schema.ListAttribute{
				Optional: true, ElementType: types.StringType, Description: "Application error types that aren't retried.",
			},
		},
	}
}

// setWorkflowOptions adds the timeouts, retry policy, memo, and search attributes to the action.
func (model scheduleModel) setWorkflowOptions(action *client.ScheduleWorkflowAction) error {
	var err error
	if action.WorkflowExecutionTimeout, err = parseScheduleDuration(model.WorkflowExecutionTimeout, "workflow_execution_timeout", 0); err != nil {
		return err
	}
	if action.WorkflowRunTimeout, err = parseScheduleDuration(model.WorkflowRunTimeout, "workflow_run_timeout", 0); err != nil {
		return err
	}
	if action.WorkflowTaskTimeout, err = parseScheduleDuration(model.WorkflowTaskTimeout, "workflow_task_timeout", 0); err != nil {
		return err
	}
	if action.RetryPolicy, err = model.WorkflowRetryPolicy.toRetryPolicy(); err != nil {
		return err
	}
	if action.TypedSearchAttributes, err = searchAttributesFromJSON(model.WorkflowSearchAttributesJSON, "workflow_search_attributes_json"); err != nil {
		return err
	}
	memoFields, err := parseJSONObject(model.WorkflowMemoJSON, "workflow_memo_json")
	if err != nil {
		return err
	}
	action.Memo = make(map[string]any, len(memoFields))
	for name, rawValue := range memoFields {
		payload, err := converter.NewJSONPayloadConverter().ToPayload(rawValue)
		if err != nil {
			return fmt.Errorf("could not encode workflow_memo_json field %q", name)
		}
		action.Memo[name] = payload
	}
	return nil
}

func (model *scheduleModel) refreshWorkflowOptions(action *client.ScheduleWorkflowAction) error {
	model.WorkflowExecutionTimeout = refreshScheduleDuration(model.WorkflowExecutionTimeout, action.WorkflowExecutionTimeout, 0)
	model.WorkflowRunTimeout = refreshScheduleDuration(model.WorkflowRunTimeout, action.WorkflowRunTimeout, 0)
	model.WorkflowTaskTimeout = refreshScheduleDuration(model.WorkflowTaskTimeout, action.WorkflowTaskTimeout, 0)
	model.WorkflowRetryPolicy = refreshWorkflowRetryPolicy(model.WorkflowRetryPolicy, action.RetryPolicy)

	memoValues := make(map[string]any, len(action.Memo))
	for name, value := range action.Memo {
		payload, ok := value.(*commonpb.Payload)
		if !ok {
			return fmt.Errorf("memo field %q did not contain a Temporal payload", name)
		}
		decodedValue, err := decodeJSONPayload(payload)
		if err != nil {
			return fmt.Errorf("memo field %q: %w", name, err)
		}
		memoValues[name] = decodedValue
	}
	var err error
	if model.WorkflowMemoJSON, err = refreshJSONObject(model.WorkflowMemoJSON, memoValues); err != nil {
		return err
	}

	searchAttributes := make(map[string]any)
	for key, value := range action.TypedSearchAttributes.GetUntypedValues() {
		searchAttributes[key.GetName()] = value
	}
	for name, payload := range action.UntypedSearchAttributes {
		if searchAttributes[name], err = decodeJSONPayload(payload); err != nil {
			return fmt.Errorf("search attribute %q: %w", name, err)
		}
	}
	model.WorkflowSearchAttributesJSON, err = refreshJSONObject(model.WorkflowSearchAttributesJSON, searchAttributes)
	return err
}

func (model *scheduleModel) refreshScheduleSearchAttributes(actual *commonpb.SearchAttributes) error {
	searchAttributes := make(map[string]any)
	for name, payload := range actual.GetIndexedFields() {
		value, err := decodeJSONPayload(payload)
		if err != nil {
			return fmt.Errorf("search attribute %q: %w", name, err)
		}
		searchAttributes[name] = value
	}
	var err error
	model.SearchAttributesJSON, err = refreshJSONObject(model.SearchAttributesJSON, searchAttributes)
	return err
}

func (model *workflowRetryPolicyModel) toRetryPolicy() (*temporal.RetryPolicy, error) {
	if model == nil {
		return nil, nil
	}
	policy := &temporal.RetryPolicy{BackoffCoefficient: defaultRetryBackoffCoefficient}
	var err error
	if policy.InitialInterval, err = parseScheduleDuration(model.InitialInterval, "initial_interval", time.Millisecond); err != nil {
		return nil, err
	}
	if policy.InitialInterval == 0 {
		policy.InitialInterval = defaultRetryInitialInterval
	}
	if policy.MaximumInterval, err = parseScheduleDuration(model.MaximumInterval, "maximum_interval", policy.InitialInterval); err != nil {
		return nil, err
	}
	if !model.BackoffCoefficient.IsNull() {
		policy.BackoffCoefficient = model.BackoffCoefficient.ValueFloat64()
	}
	if policy.BackoffCoefficient < 1 {
		return nil, fmt.Errorf("backoff_coefficient must be at least 1")
	}
	maximumAttempts := model.MaximumAttempts.ValueInt64()
	if maximumAttempts < 0 || maximumAttempts > math.MaxInt32 {
		return nil, fmt.Errorf("maximum_attempts must be from 0 to %d", math.MaxInt32)
	}
	policy.MaximumAttempts = int32(maximumAttempts)
	for _, element := range model.NonRetryableErrorTypes.Elements() {
		errorType, ok := element.(types.String)
		if !ok || errorType.ValueString() == "" {
			return nil, fmt.Errorf("non_retryable_error_types must contain non-empty strings")
		}
		policy.NonRetryableErrorTypes = append(policy.NonRetryableErrorTypes, errorType.ValueString())
	}
	return policy, nil
}

func refreshWorkflowRetryPolicy(previous *workflowRetryPolicyModel, actual *temporal.RetryPolicy) *workflowRetryPolicyModel {
	if actual == nil {
		return nil
	}
	if previous == nil {
		previous = &workflowRetryPolicyModel{NonRetryableErrorTypes: types.ListNull(types.StringType)}
	}
	initialInterval := actual.InitialInterval
	if initialInterval == 0 {
		initialInterval = defaultRetryInitialInterval
	}
	defaultMaximumInterval := initialInterval * defaultRetryMaximumMultiplier
	maximumInterval := actual.MaximumInterval
	if maximumInterval == 0 {
		maximumInterval = defaultMaximumInterval
	}
	refreshed := &workflowRetryPolicyModel{
		InitialInterval:        refreshScheduleDuration(previous.InitialInterval, initialInterval, defaultRetryInitialInterval),
		MaximumInterval:        refreshScheduleDuration(previous.MaximumInterval, maximumInterval, defaultMaximumInterval),
		BackoffCoefficient:     types.Float64Value(actual.BackoffCoefficient),
		MaximumAttempts:        types.Int64Value(int64(actual.MaximumAttempts)),
		NonRetryableErrorTypes: types.ListNull(types.StringType),
	}
	if previous.BackoffCoefficient.IsNull() && actual.BackoffCoefficient == defaultRetryBackoffCoefficient {
		refreshed.BackoffCoefficient = types.Float64Null()
	}
	if previous.MaximumAttempts.IsNull() && actual.MaximumAttempts == 0 {
		refreshed.MaximumAttempts = types.Int64Null()
	}
	if len(actual.NonRetryableErrorTypes) > 0 || !previous.NonRetryableErrorTypes.IsNull() {
		errorTypes := make([]attr.Value, len(actual.NonRetryableErrorTypes))
		for index, errorType := range actual.NonRetryableErrorTypes {
			errorTypes[index] = types.StringValue(errorType)
		}
		refreshed.NonRetryableErrorTypes = types.ListValueMust(types.StringType, errorTypes)
	}
	return refreshed
}

// searchAttributesFromJSON picks a type from each JSON value. Temporal then validates and stores the value using the
// type registered for the name, so text also works for Text and Datetime attributes.
func searchAttributesFromJSON(value jsontypes.Normalized, attribute string) (temporal.SearchAttributes, error) {
	fields, err := parseJSONObject(value, attribute)
	if err != nil {
		return temporal.SearchAttributes{}, err
	}
	updates := make([]temporal.SearchAttributeUpdate, 0, len(fields))
	for name, rawValue := range fields {
		decodedValue, err := decodeJSON(rawValue)
		if err != nil {
			return temporal.SearchAttributes{}, err
		}
		switch typedValue := decodedValue.(type) {
		case string:
			updates = append(updates, temporal.NewSearchAttributeKeyKeyword(name).ValueSet(typedValue))
		case bool:
			updates = append(updates, temporal.NewSearchAttributeKeyBool(name).ValueSet(typedValue))
		case json.Number:
			if integer, err := typedValue.Int64(); err == nil {
				updates = append(updates, temporal.NewSearchAttributeKeyInt64(name).ValueSet(integer))
				continue
			}
			number, err := typedValue.Float64()
			if err != nil {
				return temporal.SearchAttributes{}, fmt.Errorf("%s field %q is out of range", attribute, name)
			}
			updates = append(updates, temporal.NewSearchAttributeKeyFloat64(name).ValueSet(number))
		case []any:
			keywords := make([]string, len(typedValue))
			for index, element := range typedValue {
				keyword, ok := element.(string)
				if !ok {
					return temporal.SearchAttributes{}, fmt.Errorf("%s field %q must contain only strings", attribute, name)
				}
				keywords[index] = keyword
			}
			updates = append(updates, temporal.NewSearchAttributeKeyKeywordList(name).ValueSet(keywords))
		default:
			return temporal.SearchAttributes{}, fmt.Errorf("%s field %q must be a string, number, boolean, or list of strings", attribute, name)
		}
	}
	return temporal.NewSearchAttributes(updates...), nil
}

func parseJSONObject(value jsontypes.Normalized, attribute string) (map[string]json.RawMessage, error) {
	if value.IsNull() {
		return nil, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(value.ValueString()), &fields); err != nil || fields == nil {
		return nil, fmt.Errorf("%s must be a JSON object", attribute)
	}
	return fields, nil
}

func refreshJSONObject(previous jsontypes.Normalized, actual map[string]any) (jsontypes.Normalized, error) {
	if len(actual) == 0 && previous.IsNull() {
		return previous, nil
	}
	encoded, err := json.Marshal(actual)
	if err != nil {
		return previous, err
	}
	return jsontypes.NewNormalizedValue(string(encoded)), nil
}

func decodeJSONPayload(payload *commonpb.Payload) (any, error) {
	switch string(payload.GetMetadata()[converter.MetadataEncoding]) {
	case converter.MetadataEncodingJSON:
		return decodeJSON(payload.GetData())
	case converter.MetadataEncodingNil:
		return nil, nil
	default:
		return nil, fmt.Errorf("unsupported payload encoding")
	}
}

func decodeJSON(data []byte) (any, error) {
	if !json.Valid(data) {
		return nil, fmt.Errorf("invalid JSON")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	err := decoder.Decode(&value)
	return value, err
}
