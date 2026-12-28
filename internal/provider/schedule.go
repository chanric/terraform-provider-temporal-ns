package provider

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/hashicorp/terraform-plugin-framework-jsontypes/jsontypes"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringdefault"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
)

const defaultScheduleCatchupWindow = 365 * 24 * time.Hour

var (
	_ resource.ResourceWithConfigure   = &scheduleResource{}
	_ resource.ResourceWithImportState = &scheduleResource{}
)

type scheduleResource struct {
	namespace       string
	scheduleClient  client.ScheduleClient
	operatorService operatorservice.OperatorServiceClient
}

type scheduleModel struct {
	ScheduleID                   types.String              `tfsdk:"schedule_id"`
	WorkflowID                   types.String              `tfsdk:"workflow_id"`
	WorkflowType                 types.String              `tfsdk:"workflow_type"`
	WorkflowArgsJSON             jsontypes.Normalized      `tfsdk:"workflow_args_json"`
	TaskQueue                    types.String              `tfsdk:"task_queue"`
	Hour                         types.Int64               `tfsdk:"hour"`
	Minute                       types.Int64               `tfsdk:"minute"`
	DaysOfWeek                   types.Set                 `tfsdk:"days_of_week"`
	CalendarsJSON                jsontypes.Normalized      `tfsdk:"calendars_json"`
	ExclusionsJSON               jsontypes.Normalized      `tfsdk:"exclusions_json"`
	StartAt                      types.String              `tfsdk:"start_at"`
	EndAt                        types.String              `tfsdk:"end_at"`
	Intervals                    types.List                `tfsdk:"intervals"`
	Cron                         types.List                `tfsdk:"cron"`
	TimeZone                     types.String              `tfsdk:"time_zone"`
	OverlapPolicy                types.String              `tfsdk:"overlap_policy"`
	CatchupWindow                types.String              `tfsdk:"catchup_window"`
	Jitter                       types.String              `tfsdk:"jitter"`
	ActionLimit                  types.Int64               `tfsdk:"action_limit"`
	StartPaused                  types.Bool                `tfsdk:"start_paused"`
	Paused                       types.Bool                `tfsdk:"paused"`
	SearchAttributesJSON         jsontypes.Normalized      `tfsdk:"search_attributes_json"`
	WorkflowExecutionTimeout     types.String              `tfsdk:"workflow_execution_timeout"`
	WorkflowRunTimeout           types.String              `tfsdk:"workflow_run_timeout"`
	WorkflowTaskTimeout          types.String              `tfsdk:"workflow_task_timeout"`
	WorkflowRetryPolicy          *workflowRetryPolicyModel `tfsdk:"workflow_retry_policy"`
	WorkflowMemoJSON             jsontypes.Normalized      `tfsdk:"workflow_memo_json"`
	WorkflowSearchAttributesJSON jsontypes.Normalized      `tfsdk:"workflow_search_attributes_json"`
}

func (*scheduleResource) Metadata(_ context.Context, request resource.MetadataRequest, response *resource.MetadataResponse) {
	response.TypeName = request.ProviderTypeName + "_schedule"
}

func (*scheduleResource) Schema(_ context.Context, _ resource.SchemaRequest, response *resource.SchemaResponse) {
	response.Schema = schema.Schema{
		Description: "A Schedule that starts a Workflow in the configured Namespace. " +
			"Omit a Workflow timeout, retry policy, memo, or search attribute field to leave values set outside Terraform alone. Removing one that Terraform managed clears it.",
		Attributes: map[string]schema.Attribute{
			"schedule_id": schema.StringAttribute{
				Required:      true,
				Description:   "Unique Schedule ID within the Namespace. Changing it replaces the Schedule.",
				PlanModifiers: []planmodifier.String{stringplanmodifier.RequiresReplace()},
			},
			"workflow_id":   schema.StringAttribute{Required: true, Description: "Base Workflow ID for executions started by the Schedule."},
			"workflow_type": schema.StringAttribute{Required: true, Description: "Registered Workflow type the Schedule starts."},
			"task_queue":    schema.StringAttribute{Required: true, Description: "Task Queue polled by the Worker that runs this Workflow."},
			"workflow_args_json": schema.StringAttribute{
				Optional:    true,
				CustomType:  jsontypes.NormalizedType{},
				Description: "JSON array of positional Workflow arguments. Omit it or use an empty array to start the Workflow without arguments.",
			},
			"hour":   schema.Int64Attribute{Optional: true, Description: "Hour for the simple weekly calendar, from 0 to 23."},
			"minute": schema.Int64Attribute{Optional: true, Description: "Minute for the simple weekly calendar, from 0 to 59."},
			"days_of_week": schema.SetAttribute{
				Optional: true, ElementType: types.Int64Type, Description: "Days for the simple weekly calendar, from 0 (Sunday) to 6 (Saturday).",
			},
			"calendars_json": schema.StringAttribute{
				Optional: true, CustomType: jsontypes.NormalizedType{},
				Description: "JSON array of calendars with integer arrays for second, minute, hour, day_of_month, month, year, and day_of_week.",
			},
			"exclusions_json": schema.StringAttribute{
				Optional: true, CustomType: jsontypes.NormalizedType{},
				Description: "JSON array of calendars to skip, using the same fields as calendars_json and the Schedule's time_zone.",
			},
			"start_at": schema.StringAttribute{
				Optional:    true,
				Description: "Earliest matching time, inclusive, as an RFC 3339 timestamp such as 2027-01-01T00:00:00Z.",
			},
			"end_at": schema.StringAttribute{
				Optional:    true,
				Description: "Latest matching time, inclusive, as an RFC 3339 timestamp. Temporal can automatically delete the Schedule after it expires.",
			},
			"intervals": schema.ListAttribute{
				Optional: true, ElementType: types.StringType,
				Description: "Elapsed-time intervals, such as 15m or 1h/5m for an hourly interval offset by five minutes.",
			},
			"cron": schema.ListAttribute{
				Optional: true, ElementType: types.StringType,
				Description: "Temporal cron expressions, interpreted in time_zone.",
			},
			"time_zone": schema.StringAttribute{
				Optional:    true,
				Computed:    true,
				Default:     stringdefault.StaticString("UTC"),
				Description: "IANA time zone for calendar and cron rules, such as America/New_York. Defaults to UTC.",
			},
			"catchup_window": schema.StringAttribute{
				Optional:    true,
				Description: "Maximum lateness for a missed scheduled action, as a duration such as 10m. Minimum 10s. Omit it to use Temporal's default.",
			},
			"jitter": schema.StringAttribute{
				Optional:    true,
				Description: "Maximum random delay added to scheduled actions, as a duration such as 2m. Defaults to zero.",
			},
			"action_limit": schema.Int64Attribute{
				Optional:    true,
				Description: "Maximum number of future automatic actions. Creation or a change to this value sets the remaining budget. Removing it clears a previously configured limit.",
			},
			"start_paused": schema.BoolAttribute{
				Optional:    true,
				Description: "Create the Schedule paused when paused is omitted. Defaults to false and only applies at creation.",
			},
			"paused": schema.BoolAttribute{
				Optional:    true,
				Description: "Manage the live pause state. Set true to pause or false to resume. Omit to preserve the live state during updates. Takes precedence over start_paused at creation.",
			},
			"search_attributes_json": schema.StringAttribute{
				Optional: true, CustomType: jsontypes.NormalizedType{},
				Description: "JSON object of search attributes for finding the Schedule itself. Each name must be registered in the Namespace.",
			},
			"workflow_execution_timeout": schema.StringAttribute{
				Optional: true, Description: "Maximum time for a Workflow, including retries and continue-as-new, as a duration such as 24h. Defaults to no limit.",
			},
			"workflow_run_timeout": schema.StringAttribute{
				Optional: true, Description: "Maximum time for a single Workflow run, as a duration such as 1h. Defaults to no limit.",
			},
			"workflow_task_timeout": schema.StringAttribute{
				Optional: true, Description: "Maximum time for a Worker to process one Workflow Task, as a duration such as 10s. Omit it to use Temporal's default.",
			},
			"workflow_retry_policy": workflowRetryPolicySchema(),
			"workflow_memo_json": schema.StringAttribute{
				Optional: true, CustomType: jsontypes.NormalizedType{},
				Description: "JSON object of memo fields to attach to each Workflow the Schedule starts.",
			},
			"workflow_search_attributes_json": schema.StringAttribute{
				Optional: true, CustomType: jsontypes.NormalizedType{},
				Description: "JSON object of search attributes to set on each Workflow the Schedule starts. Each name must be registered in the Namespace.",
			},
			"overlap_policy": schema.StringAttribute{
				Optional:    true,
				Computed:    true,
				Default:     stringdefault.StaticString("Skip"),
				Description: "Behavior when the previous run is still active. One of Skip, BufferOne, BufferAll, CancelOther, TerminateOther, or AllowAll.",
			},
		},
	}
}

func (r *scheduleResource) Configure(_ context.Context, request resource.ConfigureRequest, response *resource.ConfigureResponse) {
	if request.ProviderData == nil {
		return
	}
	resourceData, ok := request.ProviderData.(temporalResourceData)
	if !ok {
		response.Diagnostics.AddError("Invalid provider configuration", "A Temporal Schedule client is required.")
		return
	}
	r.namespace = resourceData.namespace
	r.scheduleClient = resourceData.temporalClient.ScheduleClient()
	r.operatorService = resourceData.temporalClient.OperatorService()
}

func (r *scheduleResource) Create(ctx context.Context, request resource.CreateRequest, response *resource.CreateResponse) {
	var plannedScheduleModel scheduleModel
	response.Diagnostics.Append(request.Plan.Get(ctx, &plannedScheduleModel)...)
	if response.Diagnostics.HasError() {
		return
	}
	scheduleSpec, schedulePolicies, err := plannedScheduleModel.scheduleSettings()
	if err != nil {
		response.Diagnostics.AddError("Invalid Schedule", err.Error())
		return
	}
	workflowAction, err := plannedScheduleModel.workflowAction()
	if err != nil {
		response.Diagnostics.AddError("Invalid Workflow settings", err.Error())
		return
	}
	searchAttributes, err := plannedScheduleModel.scheduleSearchAttributes()
	if err != nil {
		response.Diagnostics.AddError("Invalid Schedule search attributes", err.Error())
		return
	}
	paused := plannedScheduleModel.StartPaused.ValueBool()
	if !plannedScheduleModel.Paused.IsNull() {
		paused = plannedScheduleModel.Paused.ValueBool()
	}
	var scheduleHandle client.ScheduleHandle
	err = r.retryUnknownSearchAttribute(ctx, func(ctx context.Context) error {
		var err error
		scheduleHandle, err = r.scheduleClient.Create(ctx, client.ScheduleOptions{
			ID:                    plannedScheduleModel.ScheduleID.ValueString(),
			Spec:                  scheduleSpec,
			Action:                workflowAction,
			Overlap:               schedulePolicies.Overlap,
			CatchupWindow:         schedulePolicies.CatchupWindow,
			TypedSearchAttributes: searchAttributes,
			Paused:                paused,
			RemainingActions:      int(plannedScheduleModel.ActionLimit.ValueInt64()),
		})
		return err
	})
	if err != nil {
		response.Diagnostics.AddError("Create Temporal Schedule", err.Error())
		return
	}
	response.Diagnostics.Append(response.State.Set(ctx, &plannedScheduleModel)...)
	if len(plannedScheduleModel.Cron.Elements()) > 0 {
		canonicalTiming, err := r.readCanonicalCronTiming(ctx, scheduleHandle)
		if err != nil {
			response.Diagnostics.AddError("Read canonical cron timing after applying Schedule", err.Error())
			return
		}
		response.Diagnostics.Append(response.Private.SetKey(ctx, cronTimingStateKey, canonicalTiming)...)
	}

}

func (*scheduleResource) ImportState(ctx context.Context, request resource.ImportStateRequest, response *resource.ImportStateResponse) {
	resource.ImportStatePassthroughID(ctx, path.Root("schedule_id"), request, response)
}

func (r *scheduleResource) Read(ctx context.Context, request resource.ReadRequest, response *resource.ReadResponse) {
	var stateScheduleModel scheduleModel
	response.Diagnostics.Append(request.State.Get(ctx, &stateScheduleModel)...)
	if response.Diagnostics.HasError() {
		return
	}
	scheduleDescription, err := r.describeSchedule(ctx, r.scheduleClient.GetHandle(ctx, stateScheduleModel.ScheduleID.ValueString()))
	var scheduleNotFoundError *serviceerror.NotFound
	if errors.As(err, &scheduleNotFoundError) {
		response.State.RemoveResource(ctx)
		return
	}
	if err != nil {
		response.Diagnostics.AddError("Read Temporal Schedule", err.Error())
		return
	}
	workflowAction, err := supportedWorkflowAction(scheduleDescription.Schedule)
	if err != nil {
		response.Diagnostics.AddError("Unsupported Temporal Schedule", err.Error())
		return
	}
	workflowType, ok := workflowAction.Workflow.(string)
	if !ok {
		response.Diagnostics.AddError("Read Temporal Schedule", "Temporal did not return a Workflow type name.")
		return
	}
	if len(workflowAction.Args) > 0 || !stateScheduleModel.WorkflowArgsJSON.IsNull() {
		workflowArgsJSON, err := workflowArgsFromPayloads(workflowAction.Args)
		if err != nil {
			response.Diagnostics.AddError("Read Workflow arguments", err.Error())
			return
		}
		stateScheduleModel.WorkflowArgsJSON = workflowArgsJSON
	}
	response.Diagnostics.Append(stateScheduleModel.refreshWorkflowOptions(workflowAction)...)
	if !stateScheduleModel.SearchAttributesJSON.IsNull() {
		if err := stateScheduleModel.refreshScheduleSearchAttributes(scheduleDescription.SearchAttributes); err != nil {
			response.Diagnostics.AddError("Read Schedule search attributes", err.Error())
		}
	}
	if response.Diagnostics.HasError() {
		return
	}
	stateScheduleModel.WorkflowType = types.StringValue(workflowType)
	stateScheduleModel.WorkflowID = types.StringValue(workflowAction.ID)
	stateScheduleModel.TaskQueue = types.StringValue(workflowAction.TaskQueue)
	timeZone := scheduleDescription.Schedule.Spec.TimeZoneName
	if timeZone == "" {
		timeZone = "UTC"
	}
	stateScheduleModel.TimeZone = types.StringValue(timeZone)

	overlapPolicy := enumspb.SCHEDULE_OVERLAP_POLICY_SKIP
	catchupWindow := defaultScheduleCatchupWindow
	if policies := scheduleDescription.Schedule.Policy; policies != nil {
		if policies.CatchupWindow != 0 {
			catchupWindow = policies.CatchupWindow
		}
		if policies.Overlap != enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED {
			overlapPolicy = policies.Overlap
		}
	}
	stateScheduleModel.OverlapPolicy = types.StringValue(overlapPolicy.String())
	stateScheduleModel.CatchupWindow = refreshScheduleDuration(stateScheduleModel.CatchupWindow, catchupWindow, defaultScheduleCatchupWindow)
	stateScheduleModel.Jitter = refreshScheduleDuration(stateScheduleModel.Jitter, scheduleDescription.Schedule.Spec.Jitter, 0)
	if !stateScheduleModel.Paused.IsNull() {
		stateScheduleModel.Paused = types.BoolValue(scheduleDescription.Schedule.State.Paused)
	}
	savedCronTiming, privateDiagnostics := request.Private.GetKey(ctx, cronTimingStateKey)
	response.Diagnostics.Append(privateDiagnostics...)
	if response.Diagnostics.HasError() {
		return
	}
	if err := stateScheduleModel.refreshTiming(*scheduleDescription.Schedule.Spec, savedCronTiming); err != nil {
		response.Diagnostics.AddError("Read Schedule timing", err.Error())
		return
	}
	if len(savedCronTiming) > 0 && len(stateScheduleModel.Cron.Elements()) == 0 {
		response.Diagnostics.Append(response.Private.SetKey(ctx, cronTimingStateKey, nil)...)
	}
	response.Diagnostics.Append(response.State.Set(ctx, &stateScheduleModel)...)
}

func (r *scheduleResource) Update(ctx context.Context, request resource.UpdateRequest, response *resource.UpdateResponse) {
	var plannedScheduleModel, stateScheduleModel scheduleModel
	response.Diagnostics.Append(request.Plan.Get(ctx, &plannedScheduleModel)...)
	response.Diagnostics.Append(request.State.Get(ctx, &stateScheduleModel)...)
	if response.Diagnostics.HasError() {
		return
	}
	scheduleSpec, schedulePolicies, err := plannedScheduleModel.scheduleSettings()
	if err != nil {
		response.Diagnostics.AddError("Invalid Schedule", err.Error())
		return
	}
	plannedWorkflowAction, err := plannedScheduleModel.workflowAction()
	if err != nil {
		response.Diagnostics.AddError("Invalid Workflow settings", err.Error())
		return
	}
	searchAttributes, err := plannedScheduleModel.scheduleSearchAttributes()
	if err != nil {
		response.Diagnostics.AddError("Invalid Schedule search attributes", err.Error())
		return
	}
	scheduleHandle := r.scheduleClient.GetHandle(ctx, plannedScheduleModel.ScheduleID.ValueString())
	updateOptions := client.ScheduleUpdateOptions{
		DoUpdate: func(updateInput client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			currentSchedule := updateInput.Description.Schedule
			currentWorkflowAction, err := supportedWorkflowAction(currentSchedule)
			if err != nil {
				return nil, err
			}
			updatedWorkflowAction := *currentWorkflowAction
			updatedWorkflowAction.ID = plannedWorkflowAction.ID
			updatedWorkflowAction.Workflow = plannedWorkflowAction.Workflow
			updatedWorkflowAction.TaskQueue = plannedWorkflowAction.TaskQueue
			updatedWorkflowAction.Args = plannedWorkflowAction.Args
			plannedScheduleModel.updateWorkflowOptions(stateScheduleModel, &updatedWorkflowAction, plannedWorkflowAction)
			updatedScheduleSpec := *currentSchedule.Spec
			updatedScheduleSpec.Calendars = scheduleSpec.Calendars
			updatedScheduleSpec.Intervals = scheduleSpec.Intervals
			updatedScheduleSpec.CronExpressions = scheduleSpec.CronExpressions
			updatedScheduleSpec.TimeZoneName = scheduleSpec.TimeZoneName
			updatedScheduleSpec.Jitter = scheduleSpec.Jitter
			updatedScheduleSpec.Skip = scheduleSpec.Skip
			updatedScheduleSpec.StartAt = scheduleSpec.StartAt
			updatedScheduleSpec.EndAt = scheduleSpec.EndAt
			updatedSchedulePolicies := client.SchedulePolicies{}
			if currentSchedule.Policy != nil {
				updatedSchedulePolicies = *currentSchedule.Policy
			}
			updatedSchedulePolicies.Overlap = schedulePolicies.Overlap
			updatedSchedulePolicies.CatchupWindow = schedulePolicies.CatchupWindow
			currentSchedule.Spec = &updatedScheduleSpec
			currentSchedule.Policy = &updatedSchedulePolicies
			currentSchedule.Action = &updatedWorkflowAction
			if !plannedScheduleModel.Paused.IsNull() {
				currentSchedule.State.Paused = plannedScheduleModel.Paused.ValueBool()
			}
			if !plannedScheduleModel.ActionLimit.Equal(stateScheduleModel.ActionLimit) {
				currentSchedule.State.LimitedActions = !plannedScheduleModel.ActionLimit.IsNull()
				currentSchedule.State.RemainingActions = int(plannedScheduleModel.ActionLimit.ValueInt64())
			}
			scheduleUpdate := &client.ScheduleUpdate{Schedule: &currentSchedule}
			if !plannedScheduleModel.SearchAttributesJSON.IsNull() || !stateScheduleModel.SearchAttributesJSON.IsNull() {
				scheduleUpdate.TypedSearchAttributes = &searchAttributes
			}
			return scheduleUpdate, nil
		},
	}
	err = r.retryUnknownSearchAttribute(ctx, func(ctx context.Context) error {
		return recoverScheduleDecoding(func() error { return scheduleHandle.Update(ctx, updateOptions) })
	})
	if err != nil {
		response.Diagnostics.AddError("Update Temporal Schedule", err.Error())
		return
	}
	response.Diagnostics.Append(response.State.Set(ctx, &plannedScheduleModel)...)
	var canonicalTiming []byte
	if len(plannedScheduleModel.Cron.Elements()) > 0 {
		canonicalTiming, err = r.readCanonicalCronTiming(ctx, scheduleHandle)
		if err != nil {
			response.Diagnostics.AddError("Read canonical cron timing after applying Schedule", err.Error())
			return
		}
	}
	response.Diagnostics.Append(response.Private.SetKey(ctx, cronTimingStateKey, canonicalTiming)...)

}

func (r *scheduleResource) Delete(ctx context.Context, request resource.DeleteRequest, response *resource.DeleteResponse) {
	var stateScheduleModel scheduleModel
	response.Diagnostics.Append(request.State.Get(ctx, &stateScheduleModel)...)
	if response.Diagnostics.HasError() {
		return
	}
	err := r.scheduleClient.GetHandle(ctx, stateScheduleModel.ScheduleID.ValueString()).Delete(ctx)
	var scheduleNotFoundError *serviceerror.NotFound
	if err != nil && !errors.As(err, &scheduleNotFoundError) {
		response.Diagnostics.AddError("Delete Temporal Schedule", err.Error())
	}
}

func (m scheduleModel) scheduleSettings() (client.ScheduleSpec, client.SchedulePolicies, error) {
	if m.ScheduleID.ValueString() == "" || m.WorkflowID.ValueString() == "" ||
		m.WorkflowType.ValueString() == "" || m.TaskQueue.ValueString() == "" {
		return client.ScheduleSpec{}, client.SchedulePolicies{}, fmt.Errorf("schedule ID, Workflow ID, Workflow type, and Task Queue must be non-empty")
	}
	actionLimit := m.ActionLimit.ValueInt64()
	if !m.ActionLimit.IsNull() && (actionLimit <= 0 || int64(int(actionLimit)) != actionLimit) {
		return client.ScheduleSpec{}, client.SchedulePolicies{}, fmt.Errorf("action_limit must be a positive integer in the Go SDK's supported range")
	}
	scheduleSpec, err := m.scheduleTiming()
	if err != nil {
		return client.ScheduleSpec{}, client.SchedulePolicies{}, err
	}

	timeZone := m.TimeZone.ValueString()
	if _, err := time.LoadLocation(timeZone); timeZone == "" || timeZone == "Local" || err != nil {
		return client.ScheduleSpec{}, client.SchedulePolicies{}, fmt.Errorf("time_zone must be UTC or an IANA time zone such as America/New_York")
	}

	policyName := m.OverlapPolicy.ValueString()
	overlapPolicy, err := enumspb.ScheduleOverlapPolicyFromString(policyName)
	if err != nil || overlapPolicy == enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED || overlapPolicy.String() != policyName {
		return client.ScheduleSpec{}, client.SchedulePolicies{}, fmt.Errorf("overlap_policy must be one of Skip, BufferOne, BufferAll, CancelOther, TerminateOther, or AllowAll")
	}

	catchupWindow, err := parseScheduleDuration(m.CatchupWindow, "catchup_window", 10*time.Second)
	if err != nil {
		return client.ScheduleSpec{}, client.SchedulePolicies{}, err
	}
	jitter, err := parseScheduleDuration(m.Jitter, "jitter", 0)
	if err != nil {
		return client.ScheduleSpec{}, client.SchedulePolicies{}, err
	}

	scheduleSpec.TimeZoneName = timeZone
	scheduleSpec.Jitter = jitter
	if err := m.setTimingConstraints(&scheduleSpec); err != nil {
		return client.ScheduleSpec{}, client.SchedulePolicies{}, err
	}
	return scheduleSpec, client.SchedulePolicies{Overlap: overlapPolicy, CatchupWindow: catchupWindow}, nil
}

func parseScheduleDuration(value types.String, attribute string, minimum time.Duration) (time.Duration, error) {
	if value.IsNull() {
		return 0, nil
	}
	duration, err := time.ParseDuration(value.ValueString())
	if err != nil || duration < minimum {
		return 0, fmt.Errorf("%s must be a duration of at least %s", attribute, minimum)
	}
	return duration, nil
}

func refreshScheduleDuration(previous types.String, actual, defaultDuration time.Duration) types.String {
	if previousDuration, err := time.ParseDuration(previous.ValueString()); err == nil && previousDuration == actual {
		return previous
	}
	if actual == defaultDuration {
		return types.StringNull()
	}
	return types.StringValue(formatScheduleDuration(actual))
}

func (m scheduleModel) calendar() (client.ScheduleCalendarSpec, error) {
	hour, minute := m.Hour.ValueInt64(), m.Minute.ValueInt64()
	if hour < 0 || hour > 23 || minute < 0 || minute > 59 {
		return client.ScheduleCalendarSpec{}, fmt.Errorf("hour must be in 0–23 and minute in 0–59")
	}
	dayOfWeekValues := m.DaysOfWeek.Elements()
	if len(dayOfWeekValues) == 0 {
		return client.ScheduleCalendarSpec{}, fmt.Errorf("days_of_week must contain at least one day")
	}
	calendarSpec := client.ScheduleCalendarSpec{
		Hour:   []client.ScheduleRange{{Start: int(hour)}},
		Minute: []client.ScheduleRange{{Start: int(minute)}},
	}
	for _, dayOfWeekValue := range dayOfWeekValues {
		day, ok := dayOfWeekValue.(types.Int64)
		if !ok || day.IsNull() || day.IsUnknown() || day.ValueInt64() < 0 || day.ValueInt64() > 6 {
			return client.ScheduleCalendarSpec{}, fmt.Errorf("days_of_week must contain integers from 0 to 6")
		}
		calendarSpec.DayOfWeek = append(calendarSpec.DayOfWeek, client.ScheduleRange{Start: int(day.ValueInt64())})
	}
	return calendarSpec, nil
}

func supportedWorkflowAction(schedule client.Schedule) (*client.ScheduleWorkflowAction, error) {
	workflowAction, ok := schedule.Action.(*client.ScheduleWorkflowAction)
	scheduleSpec := schedule.Spec
	if !ok || workflowAction == nil || scheduleSpec == nil {
		return nil, fmt.Errorf("expected a Schedule spec with a start-Workflow action")
	}
	return workflowAction, nil
}
