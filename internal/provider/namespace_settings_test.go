package provider

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hashicorp/terraform-plugin-framework-jsontypes/jsontypes"
	"github.com/hashicorp/terraform-plugin-framework/types"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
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
	for _, value := range []string{`[]`, `null`, `{"Team":null}`, `{"Team":{}}`, `{"Team":[1]}`, `{"Team":[]}`} {
		if _, err := searchAttributesFromJSON(jsontypes.NewNormalizedValue(value), "search_attributes_json"); err == nil {
			t.Errorf("expected %s to be rejected", value)
		}
	}
}

func TestRefreshJSONObjectKeepsEquivalentConfiguration(t *testing.T) {
	configured := jsontypes.NewNormalizedValue(`{"Price":1.0,"Due":"2027-01-02T03:04:05+00:00","Tags":["a"]}`)
	due := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	refreshed, err := refreshJSONObject(configured, map[string]any{"Price": 1.0, "Due": due, "Tags": []string{"a"}})
	if err != nil || refreshed != configured {
		t.Errorf("expected equivalent values to keep the configuration, got %s, %v", refreshed, err)
	}
	refreshed, err = refreshJSONObject(configured, map[string]any{"Price": 1.5, "Due": due, "Tags": []string{"a"}})
	if err != nil || refreshed == configured {
		t.Errorf("expected a changed number to show as drift, got %s, %v", refreshed, err)
	}
}

func TestTaskQueueConfigReplacesWeights(t *testing.T) {
	tooMany := serviceerror.NewInvalidArgument("too many fairness weight overrides in request: got 1200, maximum 1000")
	invalid := serviceerror.NewInvalidArgument("invalid fairness weight")
	for _, testCase := range []struct {
		name      string
		firstErr  error
		wantErr   error
		wantCalls int
	}{
		{name: "sends one request", wantCalls: 1},
		{name: "splits a request over the limit", firstErr: tooMany, wantCalls: 3},
		{name: "keeps the old weights after another error", firstErr: invalid, wantErr: invalid, wantCalls: 1},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			service := &taskQueueConfigClient{weights: map[string]float32{"old": 1}, firstErr: testCase.firstErr}
			resource := &taskQueueConfigResource{workflowServiceConnection{workflowService: service}}
			err := resource.applyConfig(t.Context(), taskQueueConfigModel{
				TaskQueue: types.StringValue("billing"), TaskQueueType: types.StringValue("Activity"),
				FairnessWeightOverrides: map[string]types.Float64{"new": types.Float64Value(2)},
			})
			if err != testCase.wantErr || len(service.updates) != testCase.wantCalls {
				t.Fatalf("got %d requests, %v", len(service.updates), err)
			}
			if first := service.updates[0]; len(first.GetSetFairnessWeightOverrides()) != 1 || len(first.GetUnsetFairnessWeightOverrides()) != 1 {
				t.Errorf("expected the first request to hold every change, got %v", first)
			}
		})
	}
}

type taskQueueConfigClient struct {
	workflowservice.WorkflowServiceClient
	weights  map[string]float32
	firstErr error
	updates  []*workflowservice.UpdateTaskQueueConfigRequest
}

func (c *taskQueueConfigClient) DescribeTaskQueue(context.Context, *workflowservice.DescribeTaskQueueRequest, ...grpc.CallOption) (*workflowservice.DescribeTaskQueueResponse, error) {
	return &workflowservice.DescribeTaskQueueResponse{Config: &taskqueuepb.TaskQueueConfig{FairnessWeightOverrides: c.weights}}, nil
}

func (c *taskQueueConfigClient) UpdateTaskQueueConfig(_ context.Context, request *workflowservice.UpdateTaskQueueConfigRequest, _ ...grpc.CallOption) (*workflowservice.UpdateTaskQueueConfigResponse, error) {
	c.updates = append(c.updates, proto.CloneOf(request))
	if len(c.updates) == 1 && c.firstErr != nil {
		return nil, c.firstErr
	}
	return &workflowservice.UpdateTaskQueueConfigResponse{}, nil
}

func TestRegisterSearchAttribute(t *testing.T) {
	service := &searchAttributeClient{addErrors: []error{serviceerror.NewUnavailable("Generated search attributes mapping unavailable."), nil}}
	resource := &searchAttributeResource{operatorService: service, registration: &sync.Mutex{}}
	if err := resource.register(context.Background(), "Team", enumspb.INDEXED_VALUE_TYPE_KEYWORD); err != nil || service.adds != 2 {
		t.Errorf("expected a storage conflict to be retried, got %d requests, %v", service.adds, err)
	}
	service.registered = map[string]enumspb.IndexedValueType{"Team": enumspb.INDEXED_VALUE_TYPE_INT}
	var conflict *searchAttributeConflictError
	if err := resource.register(context.Background(), "Team", enumspb.INDEXED_VALUE_TYPE_KEYWORD); !errors.As(err, &conflict) {
		t.Errorf("expected an existing name to be a conflict, got %v", err)
	}
	if err := resource.waitForType(context.Background(), "Team", enumspb.INDEXED_VALUE_TYPE_KEYWORD); !errors.As(err, &conflict) {
		t.Errorf("expected another type to be a conflict, got %v", err)
	}
}

type searchAttributeClient struct {
	operatorservice.OperatorServiceClient
	registered map[string]enumspb.IndexedValueType
	addErrors  []error
	listErr    error
	adds       int
}

func (c *searchAttributeClient) ListSearchAttributes(context.Context, *operatorservice.ListSearchAttributesRequest, ...grpc.CallOption) (*operatorservice.ListSearchAttributesResponse, error) {
	return &operatorservice.ListSearchAttributesResponse{CustomAttributes: c.registered}, c.listErr
}

func (c *searchAttributeClient) AddSearchAttributes(context.Context, *operatorservice.AddSearchAttributesRequest, ...grpc.CallOption) (*operatorservice.AddSearchAttributesResponse, error) {
	c.adds++
	return &operatorservice.AddSearchAttributesResponse{}, c.addErrors[c.adds-1]
}

func TestRetryUnknownSearchAttribute(t *testing.T) {
	noMapping := serviceerror.NewInvalidArgument("Namespace default has no mapping defined for search attribute Team")
	notDefined := serviceerror.NewInvalidArgument("search attribute Team is not defined")
	misspelled := serviceerror.NewInvalidArgument("Namespace default has no mapping defined for search attribute Taem")
	other := serviceerror.NewInvalidArgument("invalid schedule spec")
	for _, testCase := range []struct {
		name     string
		errs     []error
		listErr  error
		wantErr  error
		wantWait time.Duration
	}{
		{name: "waits for the cache", errs: []error{noMapping, notDefined, nil}, wantWait: 2 * time.Second},
		{name: "returns other errors at once", errs: []error{other}, wantErr: other},
		{name: "returns an unregistered name at once", errs: []error{misspelled}, wantErr: misspelled},
		{name: "waits when it can't list names", errs: []error{misspelled, nil}, listErr: other, wantWait: time.Second},
		{name: "gives up after 90 seconds", errs: []error{noMapping}, wantErr: noMapping, wantWait: 90 * time.Second},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				schedule := &scheduleResource{operatorService: &searchAttributeClient{
					registered: map[string]enumspb.IndexedValueType{"Team": enumspb.INDEXED_VALUE_TYPE_KEYWORD}, listErr: testCase.listErr,
				}}
				start, calls := time.Now(), 0
				err := schedule.retryUnknownSearchAttribute(t.Context(), func(context.Context) error {
					calls++
					return testCase.errs[min(calls, len(testCase.errs))-1]
				})
				if waited := time.Since(start); err != testCase.wantErr || waited != testCase.wantWait {
					t.Errorf("got %v after %s, want %v after %s", err, waited, testCase.wantErr, testCase.wantWait)
				}
			})
		})
	}
}

func TestScheduleSearchAttributesRejectInexactIntegers(t *testing.T) {
	for value, wantErr := range map[string]bool{`{"ID":9007199254740992}`: false, `{"ID":9007199254740993}`: true} {
		_, err := scheduleModel{SearchAttributesJSON: jsontypes.NewNormalizedValue(value)}.scheduleSearchAttributes()
		if (err != nil) != wantErr {
			t.Errorf("%s: got %v", value, err)
		}
	}
}

func TestRecoverScheduleDecoding(t *testing.T) {
	if err := recoverScheduleDecoding(func() error { panic("unable to decode") }); err == nil {
		t.Error("expected a decoding panic to become an error")
	}
}
