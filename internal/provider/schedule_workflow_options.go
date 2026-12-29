package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"regexp"
	"time"

	"github.com/hashicorp/terraform-plugin-framework-jsontypes/jsontypes"
	"github.com/hashicorp/terraform-plugin-framework/attr"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/types"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
)

const (
	defaultRetryInitialInterval    = time.Second
	defaultRetryBackoffCoefficient = 2.0
	defaultRetryMaximumMultiplier  = 100
	maxExactFloat64Integer         = int64(1 << 53)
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
		Description: "Retry policy for Workflows the Schedule starts. Removing it clears the policy.",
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
	searchAttributes, err := searchAttributesFromJSON(model.WorkflowSearchAttributesJSON, "workflow_search_attributes_json")
	if err != nil {
		return err
	}
	// Payloads without a type let Temporal give the Workflow each attribute's registered type.
	action.UntypedSearchAttributes = make(map[string]*commonpb.Payload)
	for key, value := range searchAttributes.GetUntypedValues() {
		payload, err := converter.GetDefaultDataConverter().ToPayload(value)
		if err != nil {
			return err
		}
		// Temporal accepts a one-item list for other types, but the SDK can't read it back as one of them.
		if key.GetValueType() == enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST {
			payload.Metadata["type"] = []byte(key.GetValueType().String())
		}
		action.UntypedSearchAttributes[key.GetName()] = payload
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

// updateWorkflowOptions copies the options Terraform manages, now or before this update, and leaves the others alone.
func (model scheduleModel) updateWorkflowOptions(state scheduleModel, current, planned *client.ScheduleWorkflowAction) {
	if !model.WorkflowExecutionTimeout.IsNull() || !state.WorkflowExecutionTimeout.IsNull() {
		current.WorkflowExecutionTimeout = planned.WorkflowExecutionTimeout
	}
	if !model.WorkflowRunTimeout.IsNull() || !state.WorkflowRunTimeout.IsNull() {
		current.WorkflowRunTimeout = planned.WorkflowRunTimeout
	}
	if !model.WorkflowTaskTimeout.IsNull() || !state.WorkflowTaskTimeout.IsNull() {
		current.WorkflowTaskTimeout = planned.WorkflowTaskTimeout
	}
	if model.WorkflowRetryPolicy != nil || state.WorkflowRetryPolicy != nil {
		current.RetryPolicy = planned.RetryPolicy
	}
	if !model.WorkflowMemoJSON.IsNull() || !state.WorkflowMemoJSON.IsNull() {
		current.Memo = planned.Memo
	}
	if !model.WorkflowSearchAttributesJSON.IsNull() || !state.WorkflowSearchAttributesJSON.IsNull() {
		current.TypedSearchAttributes = temporal.SearchAttributes{}
		current.UntypedSearchAttributes = planned.UntypedSearchAttributes
	}
}

// refreshWorkflowOptions reads the options Terraform manages.
func (model *scheduleModel) refreshWorkflowOptions(action *client.ScheduleWorkflowAction) diag.Diagnostics {
	var diagnostics diag.Diagnostics
	if !model.WorkflowExecutionTimeout.IsNull() {
		model.WorkflowExecutionTimeout = refreshScheduleDuration(model.WorkflowExecutionTimeout, action.WorkflowExecutionTimeout, 0)
	}
	if !model.WorkflowRunTimeout.IsNull() {
		model.WorkflowRunTimeout = refreshScheduleDuration(model.WorkflowRunTimeout, action.WorkflowRunTimeout, 0)
	}
	if !model.WorkflowTaskTimeout.IsNull() {
		model.WorkflowTaskTimeout = refreshScheduleDuration(model.WorkflowTaskTimeout, action.WorkflowTaskTimeout, 0)
	}
	if model.WorkflowRetryPolicy != nil {
		model.WorkflowRetryPolicy = refreshWorkflowRetryPolicy(model.WorkflowRetryPolicy, action.RetryPolicy)
	}
	if !model.WorkflowMemoJSON.IsNull() {
		memoJSON, err := refreshWorkflowMemo(model.WorkflowMemoJSON, action.Memo)
		if err != nil {
			memoJSON = jsontypes.NewNormalizedNull()
			diagnostics.AddWarning("Workflow memo isn't JSON",
				fmt.Sprintf("Terraform can't read the Schedule's Workflow memo: %s. Applying workflow_memo_json replaces it.", err))
		}
		model.WorkflowMemoJSON = memoJSON
	}
	if !model.WorkflowSearchAttributesJSON.IsNull() {
		if err := model.refreshWorkflowSearchAttributes(action); err != nil {
			diagnostics.AddError("Read Workflow search attributes", err.Error())
		}
	}
	return diagnostics
}

func refreshWorkflowMemo(previous jsontypes.Normalized, memo map[string]any) (jsontypes.Normalized, error) {
	memoValues := make(map[string]any, len(memo))
	for name, value := range memo {
		payload, ok := value.(*commonpb.Payload)
		if !ok {
			return previous, fmt.Errorf("field %q did not contain a Temporal payload", name)
		}
		decodedValue, err := decodeJSONPayload(payload)
		if err != nil {
			return previous, fmt.Errorf("field %q: %w", name, err)
		}
		memoValues[name] = decodedValue
	}
	return refreshJSONObject(previous, memoValues)
}

func (model *scheduleModel) refreshWorkflowSearchAttributes(action *client.ScheduleWorkflowAction) error {
	searchAttributes := make(map[string]any)
	for key, value := range action.TypedSearchAttributes.GetUntypedValues() {
		searchAttributes[key.GetName()] = value
	}
	var err error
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
			// Temporal treats an empty list as no value.
			if len(typedValue) == 0 {
				return temporal.SearchAttributes{}, fmt.Errorf("%s field %q must not be an empty list; omit the field instead", attribute, name)
			}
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

// unknownSearchAttribute matches the names in Temporal's errors about search attributes it doesn't recognize.
var unknownSearchAttribute = regexp.MustCompile(`(?:has no mapping defined for search attribute (\S+)|search attribute (\S+) is not defined)`)

// retryUnknownSearchAttribute retries while Temporal doesn't recognize a registered search attribute. Temporal checks
// names against a cache, which can take a minute to include a new one with Elasticsearch.
func (r *scheduleResource) retryUnknownSearchAttribute(ctx context.Context, call func(context.Context) error) error {
	registered := make(map[string]bool)
	isTransient := func(err error) bool {
		match := unknownSearchAttribute.FindStringSubmatch(err.Error())
		if match == nil {
			return false
		}
		name := match[1] + match[2]
		if !registered[name] {
			registered[name] = r.mayBeRegistered(ctx, name)
		}
		return registered[name]
	}
	return retryTransient(ctx, 90*time.Second, time.Second, isTransient, call)
}

// mayBeRegistered reports whether Temporal lists the search attribute, or true when the list isn't available.
func (r *scheduleResource) mayBeRegistered(ctx context.Context, name string) bool {
	response, err := r.operatorService.ListSearchAttributes(ctx, &operatorservice.ListSearchAttributesRequest{Namespace: r.namespace})
	_, exists := response.GetCustomAttributes()[name]
	return err != nil || exists
}

// describeSchedule reads a Schedule. The SDK panics when a search attribute's value doesn't match its registered type.
func (r *scheduleResource) describeSchedule(ctx context.Context, scheduleHandle client.ScheduleHandle) (*client.ScheduleDescription, error) {
	var description *client.ScheduleDescription
	err := r.retryUnknownSearchAttribute(ctx, func(ctx context.Context) error {
		return recoverScheduleDecoding(func() (err error) {
			description, err = scheduleHandle.Describe(ctx)
			return err
		})
	})
	return description, err
}

func recoverScheduleDecoding(call func() error) (err error) {
	defer func() {
		if reason := recover(); reason != nil {
			err = fmt.Errorf("a search attribute value on the Schedule doesn't match its registered type: %v", reason)
		}
	}()
	return call()
}

// scheduleSearchAttributes returns the search attributes of the Schedule itself.
func (model scheduleModel) scheduleSearchAttributes() (temporal.SearchAttributes, error) {
	const attribute = "search_attributes_json"
	searchAttributes, err := searchAttributesFromJSON(model.SearchAttributesJSON, attribute)
	if err != nil {
		return searchAttributes, err
	}
	for key, value := range searchAttributes.GetUntypedValues() {
		// Temporal converts these numbers to float64 when it updates a Schedule.
		if integer, ok := value.(int64); ok && (integer > maxExactFloat64Integer || integer < -maxExactFloat64Integer) {
			return searchAttributes, fmt.Errorf("%s field %q must be from -%d to %d", attribute, key.GetName(), maxExactFloat64Integer, maxExactFloat64Integer)
		}
	}
	return searchAttributes, nil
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
	if !previous.IsNull() && matchesJSONObject(previous, actual) {
		return previous, nil
	}
	encoded, err := json.Marshal(actual)
	if err != nil {
		return previous, err
	}
	return jsontypes.NewNormalizedValue(string(encoded)), nil
}

// matchesJSONObject reports whether the values are the same, ignoring how numbers and times are written.
func matchesJSONObject(configured jsontypes.Normalized, actual map[string]any) bool {
	configuredValue, err := decodeJSON([]byte(configured.ValueString()))
	configuredFields, ok := configuredValue.(map[string]any)
	if err != nil || !ok || len(configuredFields) != len(actual) {
		return false
	}
	for name, configuredField := range configuredFields {
		actualField, exists := actual[name]
		if !exists || !matchesJSONValue(configuredField, actualField) {
			return false
		}
	}
	return true
}

func matchesJSONValue(configured, actual any) bool {
	if actualTime, ok := actual.(time.Time); ok {
		configuredText, isText := configured.(string)
		configuredTime, err := time.Parse(time.RFC3339Nano, configuredText)
		return isText && err == nil && configuredTime.Equal(actualTime)
	}
	configuredNumber, isNumber := configured.(json.Number)
	encodedActual, err := json.Marshal(actual)
	if err != nil {
		return false
	}
	actualValue, err := decodeJSON(encodedActual)
	if err != nil {
		return false
	}
	if !isNumber {
		return reflect.DeepEqual(configured, actualValue)
	}
	actualNumber, ok := actualValue.(json.Number)
	if !ok {
		return false
	}
	configuredRational, configuredOK := new(big.Rat).SetString(configuredNumber.String())
	actualRational, actualOK := new(big.Rat).SetString(actualNumber.String())
	return configuredOK && actualOK && configuredRational.Cmp(actualRational) == 0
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
