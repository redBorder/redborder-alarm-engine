package engine

import (
	"context"
	"errors"
	"testing"
	"time"
)

type mockDruidQuerier struct {
	val   float64
	found bool
	err   error
}

func (m *mockDruidQuerier) QueryTimeseries(ctx context.Context, alarm *Alarm, start, end time.Time) (float64, bool, error) {
	return m.val, m.found, m.err
}

func TestEvaluateAlarm_UpperLimitFired(t *testing.T) {
	limit := 100.0
	alarm := &Alarm{
		ID:                1,
		TimeWindow:        300,
		UpperLimitEnabled: true,
		UpperMulLimit:     &limit,
	}

	druid := &mockDruidQuerier{val: 150.0, found: true, err: nil}
	res := EvaluateAlarm(context.Background(), alarm, druid, true)

	if !res.Fired {
		t.Errorf("Expected alarm to fire, got fired=false")
	}
	if res.Where != "upper" {
		t.Errorf("Expected where=upper, got %s", res.Where)
	}
	if res.Value == nil || *res.Value != 150.0 {
		t.Errorf("Expected value=150.0, got %v", res.Value)
	}
}

func TestEvaluateAlarm_BottomLimitFired(t *testing.T) {
	limit := 50.0
	alarm := &Alarm{
		ID:                 2,
		TimeWindow:         300,
		BottomLimitEnabled: true,
		BottomMulLimit:     &limit,
	}

	druid := &mockDruidQuerier{val: 30.0, found: true, err: nil}
	res := EvaluateAlarm(context.Background(), alarm, druid, true)

	if !res.Fired {
		t.Errorf("Expected alarm to fire, got fired=false")
	}
	if res.Where != "bottom" {
		t.Errorf("Expected where=bottom, got %s", res.Where)
	}
}

func TestEvaluateAlarm_MissingDataAsZero(t *testing.T) {
	limit := 10.0
	alarm := &Alarm{
		ID:                 3,
		TimeWindow:         300,
		BottomLimitEnabled: true,
		BottomMulLimit:     &limit,
		TreatMissingAsZero: true,
	}

	druid := &mockDruidQuerier{val: 0, found: false, err: nil}
	res := EvaluateAlarm(context.Background(), alarm, druid, true)

	if res.Fired {
		t.Errorf("Expected bottom limit alarm to be suppressed when data missing (!found), got fired=true")
	}
	if res.Where != "suppressed_missing_data" {
		t.Errorf("Expected where=suppressed_missing_data, got %s", res.Where)
	}
}

func TestEvaluateAlarm_SuppressedWhenStalled(t *testing.T) {
	limit := 10.0
	alarm := &Alarm{
		ID:                 5,
		TimeWindow:         300,
		BottomLimitEnabled: true,
		BottomMulLimit:     &limit,
		TreatMissingAsZero: true,
	}

	druid := &mockDruidQuerier{val: 0, found: false, err: nil}
	// Ingestion pipeline is stalled (isDatasourceHealthy = false)
	res := EvaluateAlarm(context.Background(), alarm, druid, false)

	if res.Fired {
		t.Errorf("Expected bottom limit alarm to be suppressed when stalled, got fired=true")
	}
	if res.Where != "suppressed_missing_data" {
		t.Errorf("Expected where=suppressed_missing_data, got %s", res.Where)
	}
}

func TestEvaluateAlarm_EqualityNeqFired(t *testing.T) {
	expected := 200.0
	alarm := &Alarm{
		ID:               6,
		TimeWindow:       300,
		EqualityEnabled:  true,
		EqualityOperator: "neq",
		EqualityValue:    &expected,
	}

	druid := &mockDruidQuerier{val: 500.0, found: true, err: nil}
	res := EvaluateAlarm(context.Background(), alarm, druid, true)

	if !res.Fired {
		t.Errorf("Expected alarm to fire when value != equality_value, got fired=false")
	}
	if res.Where != "equality" {
		t.Errorf("Expected where=equality, got %s", res.Where)
	}
}

func TestEvaluateAlarm_EqualityNeqNotFired(t *testing.T) {
	expected := 200.0
	alarm := &Alarm{
		ID:               7,
		TimeWindow:       300,
		EqualityEnabled:  true,
		EqualityOperator: "neq",
		EqualityValue:    &expected,
	}

	druid := &mockDruidQuerier{val: 200.0, found: true, err: nil}
	res := EvaluateAlarm(context.Background(), alarm, druid, true)

	if res.Fired {
		t.Errorf("Expected alarm not to fire when value == equality_value, got fired=true")
	}
}

func TestEvaluateAlarm_EqualityEqFired(t *testing.T) {
	expected := 500.0
	alarm := &Alarm{
		ID:               8,
		TimeWindow:       300,
		EqualityEnabled:  true,
		EqualityOperator: "eq",
		EqualityValue:    &expected,
	}

	druid := &mockDruidQuerier{val: 500.0, found: true, err: nil}
	res := EvaluateAlarm(context.Background(), alarm, druid, true)

	if !res.Fired {
		t.Errorf("Expected alarm to fire when value == equality_value with eq operator, got fired=false")
	}
	if res.Where != "equality" {
		t.Errorf("Expected where=equality, got %s", res.Where)
	}
}

func TestEvaluateAlarm_DruidError(t *testing.T) {
	alarm := &Alarm{ID: 4, TimeWindow: 300}
	druid := &mockDruidQuerier{err: errors.New("druid timeout")}

	res := EvaluateAlarm(context.Background(), alarm, druid, true)
	if res.Fired {
		t.Errorf("Expected fired=false on error")
	}
	if res.Where != "error" {
		t.Errorf("Expected where=error, got %s", res.Where)
	}
}
