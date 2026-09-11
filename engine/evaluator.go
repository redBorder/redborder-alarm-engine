package engine

import (
	"context"
	"time"
)

type Alarm struct {
	ID                 int64    `json:"id"`
	Name               string   `json:"name"`
	ProductType        string   `json:"product_type"`
	Datasource         string   `json:"datasource"`
	MonitorTab         string   `json:"monitor_tab"`
	SensorID           int64    `json:"sensor_id"`
	SensorName         string   `json:"sensor_name"`
	SensorUUID         string   `json:"sensor_uuid"`
	Interval           int                      `json:"interval"`
	TimeWindow         int                      `json:"time_window"`
	Aggregation        string                   `json:"aggregation"`
	Aggregations       []map[string]interface{} `json:"aggregations"`
	PostAggregations   []map[string]interface{} `json:"post_aggregations"`
	UpperLimitEnabled  bool                     `json:"upper_limit_enabled"`
	UpperMulLimit      *float64 `json:"upper_mul_limit"`
	BottomLimitEnabled bool     `json:"bottom_limit_enabled"`
	BottomMulLimit     *float64 `json:"bottom_mul_limit"`
	EqualityEnabled    bool     `json:"equality_enabled"`
	EqualityOperator   string   `json:"equality_operator"`
	EqualityValue      *float64 `json:"equality_value"`
	Condition          string   `json:"condition"`
	OutliersEnabled    bool     `json:"outliers_enabled"`
	TreatMissingAsZero bool     `json:"treat_missing_as_zero"`
	MustBeChecked      bool     `json:"must_be_checked"`
	AutoReactivate     bool     `json:"auto_reactivate"`
	InCooldown         bool     `json:"in_cooldown"`
	DeviceIDs          []string `json:"device_ids"`
	BlockedAlarmIDs    []int64  `json:"blocked_alarm_ids"`
	BlockedByAlarmIDs  []int64  `json:"blocked_by_alarm_ids"`
}

type ResultPayload struct {
	AlarmID    int64         `json:"alarm_id"`
	AlarmName  string        `json:"alarm_name,omitempty"`
	Fired      bool          `json:"fired"`
	Value      *float64      `json:"value"`
	Where      string        `json:"where"`
	WasMissing bool          `json:"was_missing,omitempty"`
	Duration   time.Duration `json:"duration,omitempty"`
	StartTime  time.Time     `json:"start_time"`
	EndTime    time.Time     `json:"end_time"`
}

type DruidQuerier interface {
	QueryTimeseries(ctx context.Context, alarm *Alarm, start, end time.Time) (float64, bool, error)
}

func EvaluateAlarm(ctx context.Context, alarm *Alarm, druid DruidQuerier, isDatasourceHealthy bool) ResultPayload {
	now := time.Now().UTC()
	startTime := now.Add(-time.Duration(alarm.TimeWindow) * time.Second)

	val, found, err := druid.QueryTimeseries(ctx, alarm, startTime, now)
	if err != nil {
		return ResultPayload{
			AlarmID:   alarm.ID,
			AlarmName: alarm.Name,
			Fired:     false,
			Where:     "error",
			StartTime: startTime,
			EndTime:   now,
		}
	}

	if !found {
		if alarm.TreatMissingAsZero {
			val = 0
		} else {
			return ResultPayload{
				AlarmID:   alarm.ID,
				AlarmName: alarm.Name,
				Fired:     false,
				Where:     "nowhere",
				StartTime: startTime,
				EndTime:   now,
			}
		}
	}

	fired := false
	whereTrigger := "nowhere"

	if alarm.UpperLimitEnabled && alarm.UpperMulLimit != nil && val >= *alarm.UpperMulLimit {
		whereTrigger = "upper"
		fired = true
	} else if alarm.BottomLimitEnabled && alarm.BottomMulLimit != nil && val <= *alarm.BottomMulLimit {
		if !isDatasourceHealthy || !found {
			whereTrigger = "suppressed_missing_data"
			fired = false
		} else {
			whereTrigger = "bottom"
			fired = true
		}
	} else if alarm.EqualityEnabled && alarm.EqualityValue != nil {
		matches := val == *alarm.EqualityValue
		switch alarm.EqualityOperator {
		case "eq":
			fired = matches
		case "neq":
			fired = !matches
		}
		if fired {
			whereTrigger = "equality"
		}
	}

	return ResultPayload{
		AlarmID:    alarm.ID,
		AlarmName:  alarm.Name,
		Fired:      fired,
		Value:      &val,
		Where:      whereTrigger,
		WasMissing: !found,
		StartTime:  startTime,
		EndTime:    now,
	}
}
