package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/hashicorp/terraform-plugin-framework-jsontypes/jsontypes"
	"github.com/hashicorp/terraform-plugin-framework/attr"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"go.temporal.io/sdk/client"
)

const cronTimingStateKey = "cron_canonical_timing"

type calendarFields struct {
	DayOfMonth []int `json:"day_of_month,omitempty"`
	DayOfWeek  []int `json:"day_of_week,omitempty"`
	Hour       []int `json:"hour,omitempty"`
	Minute     []int `json:"minute,omitempty"`
	Month      []int `json:"month,omitempty"`
	Second     []int `json:"second,omitempty"`
	Year       []int `json:"year,omitempty"`
}

type canonicalScheduleTiming struct {
	Calendars []calendarFields
	Intervals []string
}

func (model scheduleModel) usesWeeklyFields() bool {
	return !model.Hour.IsNull() || !model.Minute.IsNull() || !model.DaysOfWeek.IsNull()
}

func (model scheduleModel) scheduleTiming() (client.ScheduleSpec, error) {
	var scheduleSpec client.ScheduleSpec
	if model.usesWeeklyFields() {
		if model.Hour.IsNull() || model.Minute.IsNull() || model.DaysOfWeek.IsNull() {
			return scheduleSpec, fmt.Errorf("hour, minute, and days_of_week must be specified together")
		}
		if !model.CalendarsJSON.IsNull() || !model.Intervals.IsNull() || !model.Cron.IsNull() {
			return scheduleSpec, fmt.Errorf("hour, minute, and days_of_week cannot be combined with calendars_json, intervals, or cron")
		}
		calendarSpec, err := model.calendar()
		if err != nil {
			return scheduleSpec, err
		}
		scheduleSpec.Calendars = []client.ScheduleCalendarSpec{calendarSpec}
		return scheduleSpec, nil
	}

	calendars, err := parseScheduleCalendars(model.CalendarsJSON, "calendars_json")
	if err != nil {
		return scheduleSpec, err
	}
	scheduleSpec.Calendars = calendars
	for _, value := range model.Intervals.Elements() {
		text, ok := value.(types.String)
		if !ok {
			return scheduleSpec, fmt.Errorf("intervals must contain strings")
		}
		interval, err := parseInterval(text.ValueString())
		if err != nil {
			return scheduleSpec, err
		}
		scheduleSpec.Intervals = append(scheduleSpec.Intervals, interval)
	}
	for _, value := range model.Cron.Elements() {
		text, ok := value.(types.String)
		if !ok {
			return scheduleSpec, fmt.Errorf("cron must contain strings")
		}
		expression := strings.TrimSpace(text.ValueString())
		if expression == "" || strings.HasPrefix(expression, "TZ=") || strings.HasPrefix(expression, "CRON_TZ=") {
			return scheduleSpec, fmt.Errorf("cron expressions must be non-empty and use the resource's time_zone")
		}
		scheduleSpec.CronExpressions = append(scheduleSpec.CronExpressions, expression)
	}
	if len(scheduleSpec.Calendars)+len(scheduleSpec.Intervals)+len(scheduleSpec.CronExpressions) == 0 {
		return scheduleSpec, fmt.Errorf("configure a weekly calendar, calendars_json, intervals, or cron")
	}
	return scheduleSpec, nil
}

func parseScheduleCalendars(value jsontypes.Normalized, attribute string) ([]client.ScheduleCalendarSpec, error) {
	if value.IsNull() {
		return nil, nil
	}
	rawJSON := value.ValueString()
	decoder := json.NewDecoder(strings.NewReader(rawJSON))
	decoder.DisallowUnknownFields()
	var calendars []*calendarFields
	if err := decoder.Decode(&calendars); err != nil || calendars == nil || !json.Valid([]byte(rawJSON)) {
		return nil, fmt.Errorf("%s must be a JSON array of calendar objects with integer field arrays", attribute)
	}
	calendarSpecs := make([]client.ScheduleCalendarSpec, 0, len(calendars))
	for _, calendar := range calendars {
		if calendar == nil {
			return nil, fmt.Errorf("%s must not contain null entries", attribute)
		}
		calendarSpec, err := calendar.scheduleCalendar()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", attribute, err)
		}
		calendarSpecs = append(calendarSpecs, calendarSpec)
	}
	return calendarSpecs, nil
}

func (model scheduleModel) setTimingConstraints(scheduleSpec *client.ScheduleSpec) error {
	exclusions, err := parseScheduleCalendars(model.ExclusionsJSON, "exclusions_json")
	if err != nil {
		return err
	}
	startAt, err := parseScheduleTimestamp(model.StartAt, "start_at")
	if err != nil {
		return err
	}
	endAt, err := parseScheduleTimestamp(model.EndAt, "end_at")
	if err != nil {
		return err
	}
	if !startAt.IsZero() && !endAt.IsZero() && endAt.Before(startAt) {
		return fmt.Errorf("end_at must be at or after start_at")
	}

	scheduleSpec.Skip = exclusions
	scheduleSpec.StartAt = startAt
	scheduleSpec.EndAt = endAt
	return nil
}

func parseScheduleTimestamp(value types.String, attribute string) (time.Time, error) {
	if value.IsNull() {
		return time.Time{}, nil
	}
	timestamp, err := time.Parse(time.RFC3339, value.ValueString())
	if err != nil || timestamp.IsZero() || timestamp.UTC().Year() < 1 || timestamp.UTC().Year() > 9999 {
		return time.Time{}, fmt.Errorf("%s must be an RFC 3339 timestamp such as 2027-01-01T00:00:00Z", attribute)
	}
	return timestamp, nil
}

func refreshScheduleTimestamp(previous types.String, actual time.Time) types.String {
	if actual.IsZero() {
		return types.StringNull()
	}
	if previousTime, err := time.Parse(time.RFC3339, previous.ValueString()); err == nil && previousTime.Equal(actual) {
		return previous
	}
	return types.StringValue(actual.UTC().Format(time.RFC3339Nano))
}

func (fields calendarFields) scheduleCalendar() (client.ScheduleCalendarSpec, error) {
	var calendar client.ScheduleCalendarSpec
	for _, field := range []struct {
		name             string
		values           []int
		minimum, maximum int
		target           *[]client.ScheduleRange
	}{
		{"second", fields.Second, 0, 59, &calendar.Second},
		{"minute", fields.Minute, 0, 59, &calendar.Minute},
		{"hour", fields.Hour, 0, 23, &calendar.Hour},
		{"day_of_month", fields.DayOfMonth, 1, 31, &calendar.DayOfMonth},
		{"month", fields.Month, 1, 12, &calendar.Month},
		{"year", fields.Year, 1, 9999, &calendar.Year},
		{"day_of_week", fields.DayOfWeek, 0, 6, &calendar.DayOfWeek},
	} {
		for _, value := range field.values {
			if value < field.minimum || value > field.maximum {
				return calendar, fmt.Errorf("calendar %s must be between %d and %d", field.name, field.minimum, field.maximum)
			}
			*field.target = append(*field.target, client.ScheduleRange{Start: value})
		}
	}
	return calendar, nil
}

func parseInterval(input string) (client.ScheduleIntervalSpec, error) {
	everyText, offsetText, hasOffset := strings.Cut(input, "/")
	every, err := time.ParseDuration(everyText)
	if err != nil || every < time.Second || every%time.Second != 0 {
		return client.ScheduleIntervalSpec{}, fmt.Errorf("interval must be a positive whole-second duration, such as 15m")
	}
	var offset time.Duration
	if hasOffset {
		offset, err = time.ParseDuration(offsetText)
		if err != nil || offset < 0 || offset >= every || offset%time.Second != 0 {
			return client.ScheduleIntervalSpec{}, fmt.Errorf("interval offset must be a whole-second duration from zero up to the interval, such as 15m/5m")
		}
	}
	return client.ScheduleIntervalSpec{Every: every, Offset: offset}, nil
}

func canonicalCalendars(calendars []client.ScheduleCalendarSpec) []calendarFields {
	calendarsByKey := make(map[string]calendarFields, len(calendars))
	for _, calendar := range calendars {
		fields := calendarFields{
			Second:     rangeValues(calendar.Second, 0, 59, []int{0}),
			Minute:     rangeValues(calendar.Minute, 0, 59, []int{0}),
			Hour:       rangeValues(calendar.Hour, 0, 23, []int{0}),
			DayOfMonth: rangeValues(calendar.DayOfMonth, 1, 31, nil),
			Month:      rangeValues(calendar.Month, 1, 12, nil),
			Year:       rangeValues(calendar.Year, 1, 9999, nil),
			DayOfWeek:  rangeValues(calendar.DayOfWeek, 0, 6, nil),
		}
		key, _ := json.Marshal(fields)
		calendarsByKey[string(key)] = fields
	}
	var calendarKeys []string
	for key := range calendarsByKey {
		calendarKeys = append(calendarKeys, key)
	}
	slices.Sort(calendarKeys)

	var canonical []calendarFields
	for _, key := range calendarKeys {
		canonical = append(canonical, calendarsByKey[key])
	}
	return canonical
}

func canonicalTiming(spec client.ScheduleSpec) canonicalScheduleTiming {
	timing := canonicalScheduleTiming{Calendars: canonicalCalendars(spec.Calendars)}
	for _, interval := range spec.Intervals {
		formatted := formatScheduleDuration(interval.Every)
		if interval.Offset != 0 {
			formatted += "/" + formatScheduleDuration(interval.Offset)
		}
		timing.Intervals = append(timing.Intervals, formatted)
	}
	slices.Sort(timing.Intervals)
	timing.Intervals = slices.Compact(timing.Intervals)
	return timing
}

func formatScheduleDuration(duration time.Duration) string {
	formatted := duration.String()
	if duration%time.Minute == 0 {
		formatted = strings.TrimSuffix(formatted, "0s")
	}
	if duration%time.Hour == 0 {
		formatted = strings.TrimSuffix(formatted, "0m")
	}
	return formatted
}

// rangeValues uses nil for wildcard fields, including an omitted Year.
func rangeValues(ranges []client.ScheduleRange, minimum, maximum int, defaultValues []int) []int {
	if len(ranges) == 0 {
		return defaultValues
	}
	var values []int
	for _, scheduleRange := range ranges {
		for value := scheduleRange.Start; value <= min(maximum, max(scheduleRange.Start, scheduleRange.End)); value += max(1, scheduleRange.Step) {
			if value >= minimum {
				values = append(values, value)
			}
		}
	}
	slices.Sort(values)
	values = slices.Compact(values)
	if defaultValues == nil && len(values) == maximum-minimum+1 {
		return nil
	}
	return values
}

func (timing canonicalScheduleTiming) snapshot() []byte {
	encoded, _ := json.Marshal(timing)
	return encoded
}

func (model *scheduleModel) refreshTiming(spec client.ScheduleSpec, savedCronTiming []byte) error {
	model.StartAt = refreshScheduleTimestamp(model.StartAt, spec.StartAt)
	model.EndAt = refreshScheduleTimestamp(model.EndAt, spec.EndAt)
	exclusions, err := refreshScheduleExclusions(model.ExclusionsJSON, spec.Skip)
	if err != nil {
		return err
	}
	model.ExclusionsJSON = exclusions

	actualTiming := canonicalTiming(spec)
	if len(model.Cron.Elements()) > 0 {
		if bytes.Equal(savedCronTiming, actualTiming.snapshot()) {
			return nil
		}
	} else if desiredSpec, err := model.scheduleTiming(); err == nil && bytes.Equal(canonicalTiming(desiredSpec).snapshot(), actualTiming.snapshot()) {
		return nil
	}

	preferWeeklyFields := model.usesWeeklyFields() ||
		(model.CalendarsJSON.IsNull() && model.Intervals.IsNull() && model.Cron.IsNull())
	model.Hour = types.Int64Null()
	model.Minute = types.Int64Null()
	model.DaysOfWeek = types.SetNull(types.Int64Type)
	model.CalendarsJSON = jsontypes.NewNormalizedNull()
	model.Intervals = types.ListNull(types.StringType)
	model.Cron = types.ListNull(types.StringType)

	if preferWeeklyFields && len(actualTiming.Calendars) == 1 && len(actualTiming.Intervals) == 0 {
		calendar := actualTiming.Calendars[0]
		if len(calendar.Second) == 1 && calendar.Second[0] == 0 &&
			len(calendar.Hour) == 1 && len(calendar.Minute) == 1 &&
			len(calendar.DayOfMonth) == 0 && len(calendar.Month) == 0 && len(calendar.Year) == 0 {
			days := calendar.DayOfWeek
			if days == nil {
				days = []int{0, 1, 2, 3, 4, 5, 6}
			}
			dayValues := make([]attr.Value, 0, len(days))
			for _, day := range days {
				dayValues = append(dayValues, types.Int64Value(int64(day)))
			}
			model.Hour = types.Int64Value(int64(calendar.Hour[0]))
			model.Minute = types.Int64Value(int64(calendar.Minute[0]))
			model.DaysOfWeek = types.SetValueMust(types.Int64Type, dayValues)
			return nil
		}
	}

	if len(actualTiming.Calendars) > 0 {
		calendarsJSON, err := marshalScheduleCalendars(actualTiming.Calendars)
		if err != nil {
			return err
		}
		model.CalendarsJSON = jsontypes.NewNormalizedValue(string(calendarsJSON))
	}
	if len(actualTiming.Intervals) > 0 {
		values := make([]attr.Value, 0, len(actualTiming.Intervals))
		for _, interval := range actualTiming.Intervals {
			values = append(values, types.StringValue(interval))
		}
		model.Intervals = types.ListValueMust(types.StringType, values)
	}
	return nil
}

func refreshScheduleExclusions(previous jsontypes.Normalized, actual []client.ScheduleCalendarSpec) (jsontypes.Normalized, error) {
	actualJSON, err := marshalScheduleCalendars(canonicalCalendars(actual))
	if err != nil {
		return jsontypes.NewNormalizedNull(), err
	}
	if previousCalendars, err := parseScheduleCalendars(previous, "exclusions_json"); err == nil {
		previousJSON, err := marshalScheduleCalendars(canonicalCalendars(previousCalendars))
		if err != nil {
			return jsontypes.NewNormalizedNull(), err
		}
		if bytes.Equal(previousJSON, actualJSON) {
			return previous, nil
		}
	}
	if len(actual) == 0 {
		return jsontypes.NewNormalizedNull(), nil
	}
	return jsontypes.NewNormalizedValue(string(actualJSON)), nil
}

func marshalScheduleCalendars(calendars []calendarFields) ([]byte, error) {
	// Omit fields with the same default as the Temporal calendar API.
	for index := range calendars {
		calendar := &calendars[index]
		calendar.Second = omitDefaultZero(calendar.Second)
		calendar.Minute = omitDefaultZero(calendar.Minute)
		calendar.Hour = omitDefaultZero(calendar.Hour)
	}
	return json.Marshal(calendars)
}

func omitDefaultZero(values []int) []int {
	if len(values) == 1 && values[0] == 0 {
		return nil
	}
	return values
}

func (r *scheduleResource) readCanonicalCronTiming(ctx context.Context, scheduleHandle client.ScheduleHandle) ([]byte, error) {
	description, err := r.describeSchedule(ctx, scheduleHandle)
	if err != nil {
		return nil, err
	}
	if description.Schedule.Spec == nil {
		return nil, fmt.Errorf("the Schedule Temporal returned has no spec")
	}
	return canonicalTiming(*description.Schedule.Spec).snapshot(), nil
}
