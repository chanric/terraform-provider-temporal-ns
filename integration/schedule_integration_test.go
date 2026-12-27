//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func TestScheduleProvider(t *testing.T) {
	terraformBinary := findBinary(t, "TF_ACC_TERRAFORM_PATH", "terraform")
	temporalBinary := findBinary(t, "TEMPORAL_CLI_PATH", "temporal")
	temporalAddress, temporalClient := startTemporal(t, temporalBinary)

	cliConfigPath := buildTerraformProvider(t)

	exampleConfig, err := os.ReadFile("../examples/schedule/main.tf")
	if err != nil {
		t.Fatal(err)
	}
	scheduleClient := temporalClient.ScheduleClient()

	t.Run("LifecycleAndDrift", func(t *testing.T) {
		const scheduleID = "integration-lifecycle"
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, string(exampleConfig), temporalAddress, scheduleID)
		scheduleHandle := scheduleClient.GetHandle(t.Context(), scheduleID)

		runTerraform(0, "apply", "-auto-approve")
		checkScheduleHour(t, scheduleHandle, 8)
		runTerraform(0, "plan", "-detailed-exitcode")

		if err := scheduleHandle.Update(t.Context(), client.ScheduleUpdateOptions{
			DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
				schedule := input.Description.Schedule
				schedule.Spec.Calendars[0].Hour = []client.ScheduleRange{{Start: 10}}
				return &client.ScheduleUpdate{Schedule: &schedule}, nil
			},
		}); err != nil {
			t.Fatalf("edit Schedule outside Terraform: %v", err)
		}
		plan := runTerraform(2, "plan", "-detailed-exitcode")
		if !strings.Contains(plan, "10 -> 8") || !strings.Contains(plan, "0 to add, 1 to change, 0 to destroy") {
			t.Fatalf("expected Terraform to restore hour in place:\n%s", plan)
		}
		runTerraform(0, "apply", "-auto-approve")
		checkScheduleHour(t, scheduleHandle, 8)

		if err := scheduleHandle.Delete(t.Context()); err != nil {
			t.Fatalf("delete Schedule outside Terraform: %v", err)
		}
		plan = runTerraform(2, "plan", "-detailed-exitcode")
		if !strings.Contains(plan, "1 to add, 0 to change, 0 to destroy") {
			t.Fatalf("expected Terraform to recreate missing Schedule:\n%s", plan)
		}
		runTerraform(0, "apply", "-auto-approve")
		runTerraform(0, "destroy", "-auto-approve")
		_, err := scheduleHandle.Describe(t.Context())
		var notFound *serviceerror.NotFound
		if !errors.As(err, &notFound) {
			t.Fatalf("expected Schedule to be deleted, got %v", err)
		}
	})

	t.Run("StartPaused", func(t *testing.T) {
		const scheduleID = "integration-start-paused"
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, string(exampleConfig), temporalAddress, scheduleID)
		scheduleHandle := scheduleClient.GetHandle(t.Context(), scheduleID)

		runTerraform(0, "apply", "-auto-approve", "-var=start_paused=true")
		checkSchedulePaused(t, scheduleHandle, true)
		if err := scheduleHandle.Unpause(t.Context(), client.ScheduleUnpauseOptions{}); err != nil {
			t.Fatalf("resume Schedule outside Terraform: %v", err)
		}
		runTerraform(0, "plan", "-detailed-exitcode", "-var=start_paused=true")

		runTerraform(0, "apply", "-auto-approve", "-var=start_paused=true", "-var=hour=9")
		checkScheduleHour(t, scheduleHandle, 9)
		checkSchedulePaused(t, scheduleHandle, false)

		if err := scheduleHandle.Pause(t.Context(), client.SchedulePauseOptions{}); err != nil {
			t.Fatalf("pause Schedule outside Terraform: %v", err)
		}
		runTerraform(0, "plan", "-detailed-exitcode", "-var=start_paused=true", "-var=hour=9")
		output := runTerraform(0, "apply", "-auto-approve", "-var=start_paused=false", "-var=hour=9")
		if !strings.Contains(output, "0 added, 1 changed, 0 destroyed") {
			t.Fatalf("expected Terraform to update start_paused in place:\n%s", output)
		}
		checkSchedulePaused(t, scheduleHandle, true)
		runTerraform(0, "plan", "-detailed-exitcode", "-var=start_paused=false", "-var=hour=9")

		runTerraform(0, "destroy", "-auto-approve")
		runTerraform(0, "apply", "-auto-approve", "-var=start_paused=false")
		checkSchedulePaused(t, scheduleHandle, false)
		runTerraform(0, "destroy", "-auto-approve")
		runTerraform(0, "apply", "-auto-approve")
		checkSchedulePaused(t, scheduleHandle, false)
		runTerraform(0, "plan", "-detailed-exitcode")
		runTerraform(0, "destroy", "-auto-approve")
	})

	t.Run("ScheduleActionLimit", func(t *testing.T) {
		const scheduleID = "integration-schedule-action-limit"
		const allowConcurrentRuns = "-var=overlap_policy=AllowAll"
		config := replaceWeeklyTiming(t, string(exampleConfig), `  intervals = ["1s"]`)
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, config, temporalAddress, scheduleID)
		scheduleHandle := scheduleClient.GetHandle(t.Context(), scheduleID)

		waitForActions := func(minimumActions int) *client.ScheduleDescription {
			t.Helper()
			waitContext, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			ticker := time.NewTicker(100 * time.Millisecond)
			defer ticker.Stop()
			for {
				description, err := scheduleHandle.Describe(waitContext)
				if err != nil {
					t.Fatalf("describe Schedule: %v", err)
				}
				if description.Info.NumActions >= minimumActions {
					return description
				}
				select {
				case <-waitContext.Done():
					t.Fatalf("expected at least %d actions, got %d", minimumActions, description.Info.NumActions)
				case <-ticker.C:
				}
			}
		}

		checkExhausted := func(expectedActions int) {
			t.Helper()
			description := waitForActions(expectedActions)
			state := description.Schedule.State
			if description.Info.NumActions != expectedActions || !state.LimitedActions || state.RemainingActions != 0 {
				t.Fatalf("expected %d actions and an exhausted limit, got %d actions with limited=%t and remaining=%d",
					expectedActions, description.Info.NumActions, state.LimitedActions, state.RemainingActions)
			}
		}

		output := runTerraform(1, "apply", "-auto-approve", allowConcurrentRuns, "-var=action_limit=0")
		if !strings.Contains(output, "action_limit must be a positive integer") {
			t.Fatalf("expected a validation error for a zero limit:\n%s", output)
		}
		runTerraform(0, "apply", "-auto-approve", allowConcurrentRuns, "-var=action_limit=2")
		checkExhausted(2)
		t.Log("Temporal started two Workflows and reported zero remaining actions")
		runTerraform(0, "plan", "-detailed-exitcode", allowConcurrentRuns, "-var=action_limit=2")

		const changedTimeZone = "-var=time_zone=America/New_York"
		runTerraform(0, "apply", "-auto-approve", allowConcurrentRuns, changedTimeZone, "-var=action_limit=2")
		checkExhausted(2)
		t.Log("An unrelated Terraform update preserved the exhausted limit")

		runTerraform(0, "apply", "-auto-approve", allowConcurrentRuns, changedTimeZone, "-var=action_limit=1")
		checkExhausted(3)
		runTerraform(0, "plan", "-detailed-exitcode", allowConcurrentRuns, changedTimeZone, "-var=action_limit=1")
		t.Log("Changing action_limit to one allowed exactly one more scheduled start")

		// Cross an interval boundary before checking that the Schedule stays idle.
		time.Sleep(1100 * time.Millisecond)
		checkExhausted(3)

		if err := scheduleHandle.Trigger(t.Context(), client.ScheduleTriggerOptions{}); err != nil {
			t.Fatalf("trigger Schedule after exhausting its limit: %v", err)
		}
		checkExhausted(4)
		t.Log("A manual trigger started a Workflow while the limit was exhausted")

		runTerraform(0, "apply", "-auto-approve", allowConcurrentRuns, changedTimeZone)
		description := waitForActions(5)
		if description.Schedule.State.LimitedActions {
			t.Fatal("expected removing action_limit to allow unlimited scheduled actions")
		}
		runTerraform(0, "destroy", "-auto-approve")
	})

	t.Run("ManagedPauseState", func(t *testing.T) {
		const scheduleID = "integration-managed-pause-state"
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, string(exampleConfig), temporalAddress, scheduleID)
		scheduleHandle := scheduleClient.GetHandle(t.Context(), scheduleID)

		runTerraform(0, "apply", "-auto-approve", "-var=start_paused=true", "-var=paused=false")
		checkSchedulePaused(t, scheduleHandle, false)

		runTerraform(0, "apply", "-auto-approve", "-var=start_paused=true", "-var=paused=true")
		checkSchedulePaused(t, scheduleHandle, true)
		if err := scheduleHandle.Unpause(t.Context(), client.ScheduleUnpauseOptions{}); err != nil {
			t.Fatalf("resume Schedule outside Terraform: %v", err)
		}
		plan := runTerraform(2, "plan", "-detailed-exitcode", "-var=start_paused=true", "-var=paused=true")
		planWithoutSpacing := strings.Join(strings.Fields(plan), " ")
		if !strings.Contains(planWithoutSpacing, "paused = false -> true") {
			t.Fatalf("expected Terraform to plan a pause:\n%s", plan)
		}
		runTerraform(0, "apply", "-auto-approve", "-var=start_paused=true", "-var=paused=true")
		checkSchedulePaused(t, scheduleHandle, true)

		runTerraform(0, "apply", "-auto-approve", "-var=start_paused=true", "-var=paused=false")
		checkSchedulePaused(t, scheduleHandle, false)
		if err := scheduleHandle.Pause(t.Context(), client.SchedulePauseOptions{}); err != nil {
			t.Fatalf("pause Schedule outside Terraform: %v", err)
		}
		plan = runTerraform(2, "plan", "-detailed-exitcode", "-var=start_paused=true", "-var=paused=false")
		planWithoutSpacing = strings.Join(strings.Fields(plan), " ")
		if !strings.Contains(planWithoutSpacing, "paused = true -> false") {
			t.Fatalf("expected Terraform to plan a resume:\n%s", plan)
		}
		runTerraform(0, "apply", "-auto-approve", "-var=start_paused=true")
		checkSchedulePaused(t, scheduleHandle, true)

		if err := scheduleHandle.Unpause(t.Context(), client.ScheduleUnpauseOptions{}); err != nil {
			t.Fatalf("resume Schedule after handing off control: %v", err)
		}
		runTerraform(0, "plan", "-detailed-exitcode", "-var=start_paused=true")
		runTerraform(0, "apply", "-auto-approve", "-var=start_paused=true", "-var=hour=10")
		checkSchedulePaused(t, scheduleHandle, false)
		runTerraform(0, "destroy", "-auto-approve")
	})

	t.Run("TimeZoneAndOverlapPolicy", func(t *testing.T) {
		const scheduleID = "integration-schedule-settings"
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, string(exampleConfig), temporalAddress, scheduleID)
		scheduleHandle := scheduleClient.GetHandle(t.Context(), scheduleID)

		runTerraform(0, "apply", "-auto-approve", "-var=time_zone=America/New_York", "-var=overlap_policy=BufferOne")
		description := checkScheduleSettings(t, scheduleHandle, "America/New_York", enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE)
		location, err := time.LoadLocation("America/New_York")
		if err != nil {
			t.Fatal(err)
		}
		if len(description.Info.NextActionTimes) == 0 {
			t.Fatal("expected Temporal to report upcoming executions")
		}
		for _, actionTime := range description.Info.NextActionTimes {
			localTime := actionTime.In(location)
			if localTime.Hour() != 8 || localTime.Minute() != 0 {
				t.Fatalf("expected 08:00 in New York, got %s", localTime)
			}
		}
		runTerraform(0, "plan", "-detailed-exitcode", "-var=time_zone=America/New_York", "-var=overlap_policy=BufferOne")

		if err := scheduleHandle.Pause(t.Context(), client.SchedulePauseOptions{Note: "Integration test"}); err != nil {
			t.Fatalf("pause Schedule outside Terraform: %v", err)
		}
		output := runTerraform(0, "apply", "-auto-approve", "-var=time_zone=Europe/London", "-var=overlap_policy=AllowAll")
		if !strings.Contains(output, "0 added, 1 changed, 0 destroyed") {
			t.Fatalf("expected Terraform to update the Schedule in place:\n%s", output)
		}
		description = checkScheduleSettings(t, scheduleHandle, "Europe/London", enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL)
		if !description.Schedule.State.Paused {
			t.Fatal("expected the Schedule to remain paused after updating its settings")
		}
		runTerraform(0, "plan", "-detailed-exitcode", "-var=time_zone=Europe/London", "-var=overlap_policy=AllowAll")
		runTerraform(0, "destroy", "-auto-approve", "-var=time_zone=Europe/London", "-var=overlap_policy=AllowAll")
	})

	t.Run("CatchupWindowAndJitter", func(t *testing.T) {
		const scheduleID = "integration-catchup-and-jitter"
		config := replaceWeeklyTiming(t, string(exampleConfig), `  cron = ["0 8 * * MON-FRI"]`)
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, config, temporalAddress, scheduleID)
		scheduleHandle := scheduleClient.GetHandle(t.Context(), scheduleID)
		checkDurations := func(expectedCatchupWindow, expectedJitter time.Duration) *client.ScheduleDescription {
			t.Helper()
			description, err := scheduleHandle.Describe(t.Context())
			if err != nil {
				t.Fatalf("describe Schedule: %v", err)
			}
			if actual := description.Schedule.Policy.CatchupWindow; actual != expectedCatchupWindow {
				t.Fatalf("expected catch-up window %v, got %v", expectedCatchupWindow, actual)
			}
			if actual := description.Schedule.Spec.Jitter; actual != expectedJitter {
				t.Fatalf("expected jitter %v, got %v", expectedJitter, actual)
			}
			return description
		}

		runTerraform(0, "apply", "-auto-approve", "-var=catchup_window=600s", "-var=jitter=2m")
		description := checkDurations(10*time.Minute, 2*time.Minute)
		if len(description.Info.NextActionTimes) == 0 {
			t.Fatal("expected upcoming executions")
		}
		for _, actionTime := range description.Info.NextActionTimes {
			utcTime := actionTime.UTC()
			nominalTime := time.Date(utcTime.Year(), utcTime.Month(), utcTime.Day(), 8, 0, 0, 0, time.UTC)
			if delay := utcTime.Sub(nominalTime); delay < 0 || delay > 2*time.Minute {
				t.Fatalf("expected execution within two minutes of %v, got %v", nominalTime, utcTime)
			}
		}
		runTerraform(0, "plan", "-detailed-exitcode", "-var=catchup_window=600s", "-var=jitter=2m")

		runTerraform(0, "apply", "-auto-approve", "-var=catchup_window=30s", "-var=jitter=45s")
		checkDurations(30*time.Second, 45*time.Second)
		if err := scheduleHandle.Update(t.Context(), client.ScheduleUpdateOptions{
			DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
				schedule := input.Description.Schedule
				schedule.Policy.CatchupWindow = time.Minute
				schedule.Spec.Jitter = 10 * time.Second
				return &client.ScheduleUpdate{Schedule: &schedule}, nil
			},
		}); err != nil {
			t.Fatalf("edit durations outside Terraform: %v", err)
		}
		plan := runTerraform(2, "plan", "-detailed-exitcode", "-var=catchup_window=30s", "-var=jitter=45s")
		if !strings.Contains(plan, "catchup_window") || !strings.Contains(plan, "jitter") || strings.Contains(plan, "calendars_json") {
			t.Fatalf("expected duration drift while retaining the configured cron:\n%s", plan)
		}
		runTerraform(0, "apply", "-auto-approve", "-var=catchup_window=30s", "-var=jitter=45s")
		checkDurations(30*time.Second, 45*time.Second)

		runTerraform(0, "apply", "-auto-approve", "-var=jitter=0s")
		checkDurations(365*24*time.Hour, 0)
		runTerraform(0, "plan", "-detailed-exitcode", "-var=jitter=0s")
		runTerraform(0, "apply", "-auto-approve")
		runTerraform(0, "plan", "-detailed-exitcode")
		runTerraform(0, "destroy", "-auto-approve")
	})

	t.Run("IntervalsAndCalendar", func(t *testing.T) {
		const scheduleID = "integration-intervals-and-calendar"
		config := replaceWeeklyTiming(t, string(exampleConfig), `
  intervals = ["15m/5m"]
  calendars_json = jsonencode([{
    hour        = [9, 17]
    minute      = [30]
    day_of_week = [1, 2, 3, 4, 5]
  }])
`)
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, config, temporalAddress, scheduleID)
		runTerraform(0, "apply", "-auto-approve")
		scheduleHandle := scheduleClient.GetHandle(t.Context(), scheduleID)
		description, err := scheduleHandle.Describe(t.Context())
		if err != nil {
			t.Fatalf("describe combined Schedule: %v", err)
		}
		scheduleSpec := description.Schedule.Spec
		if !slices.Equal(scheduleSpec.Intervals, []client.ScheduleIntervalSpec{{Every: 15 * time.Minute, Offset: 5 * time.Minute}}) {
			t.Fatalf("unexpected intervals: %+v", scheduleSpec.Intervals)
		}
		if len(scheduleSpec.Calendars) != 1 ||
			!matchesCalendarTimes(scheduleSpec.Calendars[0].Hour, 9, 17) ||
			!matchesCalendarTimes(scheduleSpec.Calendars[0].Minute, 30) {
			t.Fatalf("unexpected calendar: %+v", scheduleSpec.Calendars)
		}
		runTerraform(0, "plan", "-detailed-exitcode")
		runTerraform(0, "destroy", "-auto-approve")
	})

	t.Run("CalendarExclusions", func(t *testing.T) {
		const scheduleID = "integration-calendar-exclusions"
		const exclusionsArgument = `-var=exclusions_json=[{"hour":[8,8],"day_of_week":[0]}]`
		config := replaceWeeklyTiming(t, string(exampleConfig), `  cron = ["0 8 * * *"]`)
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, config, temporalAddress, scheduleID)
		scheduleHandle := scheduleClient.GetHandle(t.Context(), scheduleID)

		checkSundayExclusion := func(expectExcluded bool) {
			t.Helper()
			description, err := scheduleHandle.Describe(t.Context())
			if err != nil {
				t.Fatalf("describe Schedule: %v", err)
			}
			if len(description.Info.NextActionTimes) < 7 {
				t.Fatalf("expected at least a week of upcoming actions, got %v", description.Info.NextActionTimes)
			}
			hasSundayAction := slices.ContainsFunc(description.Info.NextActionTimes, func(actionTime time.Time) bool {
				return actionTime.UTC().Weekday() == time.Sunday
			})
			if hasSundayAction == expectExcluded {
				t.Fatalf("expected Sunday exclusions enabled=%t, got upcoming actions %v", expectExcluded, description.Info.NextActionTimes)
			}
		}

		runTerraform(0, "apply", "-auto-approve", exclusionsArgument)
		checkSundayExclusion(true)
		runTerraform(0, "plan", "-detailed-exitcode", exclusionsArgument)

		if err := scheduleHandle.Update(t.Context(), client.ScheduleUpdateOptions{
			DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
				schedule := input.Description.Schedule
				schedule.Spec.Skip = nil
				return &client.ScheduleUpdate{Schedule: &schedule}, nil
			},
		}); err != nil {
			t.Fatalf("clear exclusions outside Terraform: %v", err)
		}
		plan := runTerraform(2, "plan", "-detailed-exitcode", exclusionsArgument)
		if !strings.Contains(plan, "exclusions_json") || strings.Contains(plan, "calendars_json") {
			t.Fatalf("expected exclusions drift while retaining the configured cron:\n%s", plan)
		}
		runTerraform(0, "apply", "-auto-approve", exclusionsArgument)
		checkSundayExclusion(true)

		runTerraform(0, "apply", "-auto-approve", "-var=exclusions_json=[]")
		checkSundayExclusion(false)
		runTerraform(0, "plan", "-detailed-exitcode", "-var=exclusions_json=[]")
		runTerraform(0, "destroy", "-auto-approve")
	})

	t.Run("ScheduleTimeBounds", func(t *testing.T) {
		const scheduleID = "integration-schedule-time-bounds"
		config := replaceWeeklyTiming(t, string(exampleConfig), `  cron = ["0 8 * * *"]`)
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, config, temporalAddress, scheduleID)
		scheduleHandle := scheduleClient.GetHandle(t.Context(), scheduleID)

		now := time.Now().UTC()
		startAt := time.Date(now.Year(), now.Month(), now.Day()+2, 8, 0, 0, 0, time.UTC)
		endAt := startAt.AddDate(0, 0, 1)
		startArgument := "-var=start_at=" + startAt.In(time.FixedZone("UTC-5", -5*60*60)).Format(time.RFC3339)
		endArgument := "-var=end_at=" + endAt.Format(time.RFC3339)

		checkTimeBounds := func(expectedStart, expectedEnd time.Time, expectedActionTimes ...time.Time) {
			t.Helper()
			description, err := scheduleHandle.Describe(t.Context())
			if err != nil {
				t.Fatalf("describe Schedule: %v", err)
			}
			spec := description.Schedule.Spec
			if !spec.StartAt.Equal(expectedStart) || !spec.EndAt.Equal(expectedEnd) {
				t.Fatalf("expected bounds %v to %v, got %v to %v", expectedStart, expectedEnd, spec.StartAt, spec.EndAt)
			}
			if len(expectedActionTimes) > 0 && !slices.EqualFunc(description.Info.NextActionTimes, expectedActionTimes, time.Time.Equal) {
				t.Fatalf("expected next actions %v, got %v", expectedActionTimes, description.Info.NextActionTimes)
			}
		}

		output := runTerraform(1, "apply", "-auto-approve", endArgument, "-var=start_at="+endAt.AddDate(0, 0, 1).Format(time.RFC3339))
		if !strings.Contains(output, "end_at must be at or after start_at") {
			t.Fatalf("expected an error for inverted time bounds:\n%s", output)
		}
		runTerraform(0, "apply", "-auto-approve", startArgument, endArgument)
		checkTimeBounds(startAt, endAt, startAt, endAt)
		runTerraform(0, "plan", "-detailed-exitcode", startArgument, endArgument)

		if err := scheduleHandle.Update(t.Context(), client.ScheduleUpdateOptions{
			DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
				schedule := input.Description.Schedule
				schedule.Spec.StartAt = endAt
				schedule.Spec.EndAt = endAt.AddDate(0, 0, 1)
				return &client.ScheduleUpdate{Schedule: &schedule}, nil
			},
		}); err != nil {
			t.Fatalf("edit bounds outside Terraform: %v", err)
		}
		plan := runTerraform(2, "plan", "-detailed-exitcode", startArgument, endArgument)
		if !strings.Contains(plan, "start_at") || !strings.Contains(plan, "end_at") || strings.Contains(plan, "calendars_json") {
			t.Fatalf("expected bounds drift while retaining the configured cron:\n%s", plan)
		}
		runTerraform(0, "apply", "-auto-approve", startArgument, endArgument)
		checkTimeBounds(startAt, endAt, startAt, endAt)

		runTerraform(0, "apply", "-auto-approve", startArgument)
		checkTimeBounds(startAt, time.Time{})
		runTerraform(0, "plan", "-detailed-exitcode", startArgument)

		runTerraform(0, "apply", "-auto-approve")
		checkTimeBounds(time.Time{}, time.Time{})
		runTerraform(0, "plan", "-detailed-exitcode")
		runTerraform(0, "destroy", "-auto-approve")
	})

	t.Run("ImportCanonicalCronAndInterval", func(t *testing.T) {
		const scheduleID = "integration-import-canonical-timing"
		config := replaceWeeklyTiming(t, string(exampleConfig), `
  intervals = ["15m/5m"]
  calendars_json = jsonencode([{
    hour        = [9, 17]
    day_of_week = [1, 2, 3, 4, 5]
  }])
`)
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, config, temporalAddress, scheduleID)
		_, err := scheduleClient.Create(t.Context(), client.ScheduleOptions{
			ID: scheduleID,
			Spec: client.ScheduleSpec{
				CronExpressions: []string{"0 9,17 * * MON-FRI"},
				Intervals:       []client.ScheduleIntervalSpec{{Every: 15 * time.Minute, Offset: 5 * time.Minute}},
			},
			Action: &client.ScheduleWorkflowAction{
				ID: "weekday-greeting", Workflow: "Greeting", TaskQueue: "demo",
			},
		})
		if err != nil {
			t.Fatalf("create Schedule outside Terraform: %v", err)
		}
		runTerraform(0, "import", "temporalns_schedule.weekday", scheduleID)
		runTerraform(0, "plan", "-detailed-exitcode")
		runTerraform(0, "destroy", "-auto-approve")
	})

	t.Run("CronRefreshAndDrift", func(t *testing.T) {
		const scheduleID = "integration-cron"
		config := replaceWeeklyTiming(t, string(exampleConfig), `  cron = ["0 9,17 * * MON-FRI"]`)
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, config, temporalAddress, scheduleID)
		runTerraform(0, "apply", "-auto-approve")
		scheduleHandle := scheduleClient.GetHandle(t.Context(), scheduleID)
		description, err := scheduleHandle.Describe(t.Context())
		if err != nil {
			t.Fatalf("describe cron Schedule: %v", err)
		}
		if len(description.Schedule.Spec.Calendars) != 1 ||
			!matchesCalendarTimes(description.Schedule.Spec.Calendars[0].Hour, 9, 17) {
			t.Fatalf("unexpected canonical cron calendar: %+v", description.Schedule.Spec.Calendars)
		}
		runTerraform(0, "plan", "-detailed-exitcode")

		err = scheduleHandle.Update(t.Context(), client.ScheduleUpdateOptions{
			DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
				schedule := input.Description.Schedule
				schedule.Spec.Calendars[0].Hour = []client.ScheduleRange{{Start: 10}}
				return &client.ScheduleUpdate{Schedule: &schedule}, nil
			},
		})
		if err != nil {
			t.Fatalf("change cron timing outside Terraform: %v", err)
		}
		plan := runTerraform(2, "plan", "-detailed-exitcode")
		if !strings.Contains(plan, "0 to add, 1 to change, 0 to destroy") {
			t.Fatalf("expected Terraform to restore cron in place:\n%s", plan)
		}
		runTerraform(0, "apply", "-auto-approve")
		runTerraform(0, "plan", "-detailed-exitcode")
		runTerraform(0, "destroy", "-auto-approve")
	})

	t.Run("WorkflowArguments", func(t *testing.T) {
		const scheduleID = "integration-workflow-arguments"
		const taskQueue = "integration-workflow-arguments"
		config := strings.Replace(string(exampleConfig), `"demo"`, fmt.Sprintf("%q", taskQueue), 1)
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, config, temporalAddress, scheduleID)
		scheduleHandle := scheduleClient.GetHandle(t.Context(), scheduleID)

		workflowWorker := worker.New(temporalClient, taskQueue, worker.Options{})
		workflowWorker.RegisterWorkflowWithOptions(
			func(_ workflow.Context, name string, options workflowArgumentOptions) (workflowArgumentResult, error) {
				return workflowArgumentResult{Name: name, Options: options}, nil
			},
			workflow.RegisterOptions{Name: "Greeting"},
		)
		if err := workflowWorker.Start(); err != nil {
			t.Fatalf("start Workflow Worker: %v", err)
		}
		t.Cleanup(workflowWorker.Stop)

		const initialArgs = `-var=workflow_args_json=[ "Ada", { "enabled": true, "count": 9007199254740993 } ]`
		runTerraform(0, "apply", "-auto-approve", initialArgs)
		if err := scheduleHandle.Pause(t.Context(), client.SchedulePauseOptions{Note: "Trigger explicitly in the test"}); err != nil {
			t.Fatalf("pause Schedule: %v", err)
		}
		firstRunID, result := triggerScheduleAndReadResult(t, scheduleHandle, temporalClient, "")
		want := workflowArgumentResult{Name: "Ada", Options: workflowArgumentOptions{Count: 9007199254740993, Enabled: true}}
		if result != want {
			t.Fatalf("first Workflow result = %#v, want %#v", result, want)
		}
		runTerraform(0, "plan", "-detailed-exitcode", initialArgs)

		const updatedArgs = `-var=workflow_args_json=["Grace",{"count":7,"enabled":false}]`
		output := runTerraform(0, "apply", "-auto-approve", updatedArgs)
		if !strings.Contains(output, "0 added, 1 changed, 0 destroyed") {
			t.Fatalf("expected Terraform to update the Schedule in place:\n%s", output)
		}
		_, result = triggerScheduleAndReadResult(t, scheduleHandle, temporalClient, firstRunID)
		want = workflowArgumentResult{Name: "Grace", Options: workflowArgumentOptions{Count: 7}}
		if result != want {
			t.Fatalf("updated Workflow result = %#v, want %#v", result, want)
		}
		runTerraform(0, "plan", "-detailed-exitcode", updatedArgs)

		runTerraform(0, "apply", "-auto-approve")
		description, err := scheduleHandle.Describe(t.Context())
		if err != nil {
			t.Fatalf("describe Schedule after removing arguments: %v", err)
		}
		action, ok := description.Schedule.Action.(*client.ScheduleWorkflowAction)
		if !ok || len(action.Args) != 0 {
			t.Fatalf("expected no arguments after removing workflow_args_json, got %#v", description.Schedule.Action)
		}
		runTerraform(0, "plan", "-detailed-exitcode")
		runTerraform(0, "destroy", "-auto-approve")
	})

	t.Run("ImportExistingSchedule", func(t *testing.T) {
		const scheduleID = "integration-import"
		runTerraform := configureTerraform(t, terraformBinary, cliConfigPath, string(exampleConfig), temporalAddress, scheduleID)
		startAt := time.Now().UTC().AddDate(0, 0, 2).Truncate(time.Second)
		endAt := startAt.AddDate(0, 1, 0)
		scheduleHandle, err := scheduleClient.Create(t.Context(), client.ScheduleOptions{
			ID: scheduleID,
			Spec: client.ScheduleSpec{
				CronExpressions: []string{"0 8 * * 1-5"},
				TimeZoneName:    "America/New_York",
				Jitter:          2 * time.Minute,
				StartAt:         startAt,
				EndAt:           endAt,
				Skip: []client.ScheduleCalendarSpec{{
					Month:      []client.ScheduleRange{{Start: 12}},
					DayOfMonth: []client.ScheduleRange{{Start: 25}},
					Hour:       []client.ScheduleRange{{Start: 8}},
				}},
			},
			Overlap:       enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
			CatchupWindow: 10 * time.Minute,
			Action: &client.ScheduleWorkflowAction{
				ID:        "weekday-greeting",
				Workflow:  "Greeting",
				TaskQueue: "demo",
				Args: []any{"Ada", struct {
					Enabled bool  `json:"enabled"`
					Count   int64 `json:"count"`
				}{Enabled: true, Count: 3}, nil},
			},
		})
		if err != nil {
			t.Fatalf("create Schedule outside Terraform: %v", err)
		}

		const importedArgs = `-var=workflow_args_json=[ "Ada", { "enabled": true, "count": 3 }, null ]`
		configVariables := []string{
			"-var=time_zone=America/New_York", "-var=overlap_policy=BufferOne", "-var=catchup_window=10m", "-var=jitter=2m", importedArgs,
			"-var=start_at=" + startAt.Format(time.RFC3339), "-var=end_at=" + endAt.Format(time.RFC3339),
			`-var=exclusions_json=[{"month":[12],"day_of_month":[25],"hour":[8]}]`,
		}
		importArguments := append([]string{"import"}, configVariables...)
		runTerraform(0, append(importArguments, "temporalns_schedule.weekday", scheduleID)...)
		runTerraform(0, append([]string{"plan", "-detailed-exitcode"}, configVariables...)...)
		checkScheduleHour(t, scheduleHandle, 8)
		checkScheduleSettings(t, scheduleHandle, "America/New_York", enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE)
	})
}

type workflowArgumentOptions struct {
	Count   int64 `json:"count"`
	Enabled bool  `json:"enabled"`
}

type workflowArgumentResult struct {
	Name    string
	Options workflowArgumentOptions
}

func triggerScheduleAndReadResult(t *testing.T, scheduleHandle client.ScheduleHandle, temporalClient client.Client, previousRunID string) (string, workflowArgumentResult) {
	t.Helper()
	contextWithTimeout, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := scheduleHandle.Trigger(contextWithTimeout, client.ScheduleTriggerOptions{
		Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
	}); err != nil {
		t.Fatalf("trigger Schedule: %v", err)
	}
	for contextWithTimeout.Err() == nil {
		description, err := scheduleHandle.Describe(contextWithTimeout)
		if err != nil {
			t.Fatalf("describe triggered Schedule: %v", err)
		}
		for _, actionResult := range description.Info.RecentActions {
			execution := actionResult.StartWorkflowResult
			if execution == nil || execution.FirstExecutionRunID == previousRunID {
				continue
			}
			var workflowResult workflowArgumentResult
			run := temporalClient.GetWorkflow(contextWithTimeout, execution.WorkflowID, execution.FirstExecutionRunID)
			if err := run.Get(contextWithTimeout, &workflowResult); err != nil {
				t.Fatalf("get scheduled Workflow result: %v", err)
			}
			return execution.FirstExecutionRunID, workflowResult
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("Schedule trigger did not start a Workflow")
	return "", workflowArgumentResult{}
}

func startTemporal(t *testing.T, temporalBinary string) (string, client.Client) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_, port, err := net.SplitHostPort(address)
	listener.Close()
	if err != nil {
		t.Fatal(err)
	}

	logPath := filepath.Join(t.TempDir(), "temporal.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	server := exec.Command(temporalBinary, "server", "start-dev", "--ip", "127.0.0.1", "--port", port, "--headless",
		// Production servers cache search attributes. The dev server doesn't by default.
		"--dynamic-config-value", "system.forceSearchAttributesCacheRefreshOnRead=false")
	server.Stdout = logFile
	server.Stderr = logFile
	if err := server.Start(); err != nil {
		t.Fatalf("start Temporal development server: %v", err)
	}
	t.Cleanup(func() {
		_ = server.Process.Kill()
		_ = server.Wait()
	})

	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		connectContext, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		temporalClient, err := client.DialContext(connectContext, client.Options{
			HostPort: address, Namespace: "default",
		})
		cancel()
		if err == nil {
			t.Cleanup(temporalClient.Close)
			return address, temporalClient
		}
		time.Sleep(100 * time.Millisecond)
	}
	logs, _ := os.ReadFile(logPath)
	t.Fatalf("Temporal development server did not become ready:\n%s", logs)
	return "", nil
}

func buildTerraformProvider(t *testing.T) string {
	t.Helper()
	providerDirectory := t.TempDir()
	providerBinary := filepath.Join(providerDirectory, "terraform-provider-temporal-ns")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", providerBinary, "..")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build provider: %v\n%s", err, output)
	}

	cliConfigPath := filepath.Join(providerDirectory, "dev.tfrc")
	writeFile(t, cliConfigPath, fmt.Sprintf(`
provider_installation {
  dev_overrides {
    "chanric/temporal-ns" = %q
  }
  direct {}
}
`, filepath.ToSlash(providerDirectory)))

	return cliConfigPath
}

func configureTerraform(t *testing.T, terraformBinary, cliConfigPath, exampleConfig, temporalAddress, scheduleID string) func(int, ...string) string {
	t.Helper()
	directory := t.TempDir()
	exampleConfig = strings.Replace(exampleConfig, `"localhost:7233"`, fmt.Sprintf("%q", temporalAddress), 1)
	exampleConfig = strings.Replace(exampleConfig, `"weekday-demo"`, fmt.Sprintf("%q", scheduleID), 1)
	writeFile(t, filepath.Join(directory, "main.tf"), exampleConfig)
	return func(expectedExitCode int, args ...string) string {
		t.Helper()
		args = append(args, "-no-color")
		commandContext, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		terraformCommand := exec.CommandContext(commandContext, terraformBinary, args...)
		terraformCommand.Dir = directory
		environment := slices.DeleteFunc(terraformCommand.Environ(), func(entry string) bool {
			name, _, _ := strings.Cut(entry, "=")
			return strings.HasPrefix(name, "TF_CLI_ARGS") || strings.HasPrefix(name, "TF_VAR_") ||
				name == "TF_DATA_DIR" || name == "TF_WORKSPACE"
		})
		terraformCommand.Env = append(environment, "TF_CLI_CONFIG_FILE="+cliConfigPath, "TF_IN_AUTOMATION=1", "TEMPORAL_API_KEY=")
		output, err := terraformCommand.CombinedOutput()
		if terraformCommand.ProcessState == nil || terraformCommand.ProcessState.ExitCode() != expectedExitCode {
			t.Fatalf("terraform %s: expected exit %d, got %v\n%s", strings.Join(args, " "), expectedExitCode, err, output)
		}
		return string(output)
	}
}

func checkScheduleSettings(t *testing.T, scheduleHandle client.ScheduleHandle, expectedTimeZone string, expectedOverlapPolicy enumspb.ScheduleOverlapPolicy) *client.ScheduleDescription {
	t.Helper()
	description, err := scheduleHandle.Describe(t.Context())
	if err != nil {
		t.Fatalf("describe Schedule: %v", err)
	}
	if got := description.Schedule.Spec.TimeZoneName; got != expectedTimeZone {
		t.Fatalf("time zone = %q, want %q", got, expectedTimeZone)
	}
	if got := description.Schedule.Policy.Overlap; got != expectedOverlapPolicy {
		t.Fatalf("overlap policy = %s, want %s", got, expectedOverlapPolicy)
	}
	return description
}

func checkSchedulePaused(t *testing.T, scheduleHandle client.ScheduleHandle, expectedPaused bool) {
	t.Helper()
	description, err := scheduleHandle.Describe(t.Context())
	if err != nil {
		t.Fatalf("describe Schedule: %v", err)
	}
	if description.Schedule.State.Paused != expectedPaused {
		t.Fatalf("expected paused=%t, got %t", expectedPaused, description.Schedule.State.Paused)
	}
}

func checkScheduleHour(t *testing.T, scheduleHandle client.ScheduleHandle, expectedHour int) {
	t.Helper()
	scheduleDescription, err := scheduleHandle.Describe(t.Context())
	if err != nil {
		t.Fatalf("describe Schedule: %v", err)
	}
	calendarSpecs := scheduleDescription.Schedule.Spec.Calendars
	if len(calendarSpecs) != 1 || len(calendarSpecs[0].Hour) != 1 || calendarSpecs[0].Hour[0].Start != expectedHour {
		t.Fatalf("expected one calendar at hour %d, got %+v", expectedHour, calendarSpecs)
	}
}

func replaceWeeklyTiming(t *testing.T, config, timing string) string {
	t.Helper()
	lines := strings.Split(config, "\n")
	for index, line := range lines {
		attribute, _, found := strings.Cut(line, "=")
		if found && slices.Contains([]string{"hour", "minute", "days_of_week"}, strings.TrimSpace(attribute)) {
			lines[index] = ""
		}
	}
	config = strings.Join(lines, "\n")
	resourceEnd := strings.LastIndex(config, "\n}")
	if resourceEnd < 0 {
		t.Fatal("Schedule resource block has no closing brace")
	}
	return config[:resourceEnd] + "\n" + timing + config[resourceEnd:]
}

func matchesCalendarTimes(ranges []client.ScheduleRange, expected ...int) bool {
	var actual []int
	for _, scheduleRange := range ranges {
		for value := scheduleRange.Start; value <= max(scheduleRange.Start, scheduleRange.End); value += max(1, scheduleRange.Step) {
			actual = append(actual, value)
		}
	}
	slices.Sort(actual)
	return slices.Equal(slices.Compact(actual), expected)
}

func findBinary(t *testing.T, environmentVariable, defaultBinary string) string {
	t.Helper()
	binary := os.Getenv(environmentVariable)
	if binary == "" {
		binary = defaultBinary
	}
	path, err := exec.LookPath(binary)
	if err != nil {
		t.Fatalf("find %s: %v. Set %s to its executable path", defaultBinary, err, environmentVariable)
	}
	return path
}

func writeFile(t *testing.T, path, contents string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
}
