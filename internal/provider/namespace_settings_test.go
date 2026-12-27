package provider

import (
	"testing"
	"time"

	"github.com/hashicorp/terraform-plugin-framework-jsontypes/jsontypes"
	"github.com/hashicorp/terraform-plugin-framework/types"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/temporal"
)

func TestRefreshFloat32(t *testing.T) {
	for _, testCase := range []struct {
		name     string
		previous types.Float64
		actual   float32
		want     float64
	}{
		{name: "keeps the configured digits", previous: types.Float64Value(12.3000000001), actual: 12.3, want: 12.3000000001},
		{name: "uses the short decimal without a previous value", previous: types.Float64Null(), actual: 0.1, want: 0.1},
		{name: "reports a changed value", previous: types.Float64Value(5), actual: 0.1, want: 0.1},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			if got := refreshFloat32(testCase.previous, testCase.actual).ValueFloat64(); got != testCase.want {
				t.Errorf("got %v, want %v", got, testCase.want)
			}
		})
	}
}

func TestTaskQueueConfigUpdateRequest(t *testing.T) {
	current := &taskqueuepb.TaskQueueConfig{
		QueueRateLimit:          &taskqueuepb.RateLimitConfig{RateLimit: &taskqueuepb.RateLimit{RequestsPerSecond: 10}},
		FairnessWeightOverrides: map[string]float32{"keep": 2, "change": 3, "remove": 4},
	}
	model := taskQueueConfigModel{
		TaskQueue: types.StringValue("billing"), TaskQueueType: types.StringValue("Activity"),
		QueueRateLimit: types.Float64Null(), FairnessKeyRateLimit: types.Float64Value(0),
		FairnessWeightOverrides: map[string]types.Float64{"keep": types.Float64Value(2), "change": types.Float64Value(5)},
	}
	request, err := model.toUpdateRequest(current)
	if err != nil {
		t.Fatal(err)
	}
	if request.GetUpdateQueueRateLimit() == nil || request.GetUpdateQueueRateLimit().GetRateLimit() != nil {
		t.Errorf("expected the omitted queue rate limit to be removed, got %v", request.GetUpdateQueueRateLimit())
	}
	if request.GetUpdateFairnessKeyRateLimitDefault().GetRateLimit() == nil {
		t.Error("expected a zero fairness key rate limit to be set")
	}
	if set := request.GetSetFairnessWeightOverrides(); len(set) != 1 || set["change"] != 5 {
		t.Errorf("expected only the changed weight to be set, got %v", set)
	}
	if unset := request.GetUnsetFairnessWeightOverrides(); len(unset) != 1 || unset[0] != "remove" {
		t.Errorf("expected only the omitted weight to be unset, got %v", unset)
	}

	model.QueueRateLimit, model.FairnessKeyRateLimit = types.Float64Value(10), types.Float64Null()
	model.FairnessWeightOverrides = map[string]types.Float64{
		"keep": types.Float64Value(2), "change": types.Float64Value(3), "remove": types.Float64Value(4),
	}
	if request, err = model.toUpdateRequest(current); err != nil || request != nil {
		t.Errorf("expected no request when settings match, got %v, %v", request, err)
	}
}

func TestRefreshWorkflowRetryPolicy(t *testing.T) {
	refreshed := refreshWorkflowRetryPolicy(nil, &temporal.RetryPolicy{
		InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: 100 * time.Second,
	})
	if !refreshed.InitialInterval.IsNull() || !refreshed.BackoffCoefficient.IsNull() || !refreshed.MaximumInterval.IsNull() ||
		!refreshed.MaximumAttempts.IsNull() || !refreshed.NonRetryableErrorTypes.IsNull() {
		t.Errorf("expected Temporal's defaults to be omitted, got %+v", refreshed)
	}
}

func TestSearchAttributesFromJSONRejectsUnsupportedValues(t *testing.T) {
	for _, value := range []string{`[]`, `null`, `{"Team":null}`, `{"Team":{}}`, `{"Team":[1]}`} {
		if _, err := searchAttributesFromJSON(jsontypes.NewNormalizedValue(value), "search_attributes_json"); err == nil {
			t.Errorf("expected %s to be rejected", value)
		}
	}
}
