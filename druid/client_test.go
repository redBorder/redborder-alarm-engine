package druid

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"redborder-alarm-engine/engine"
)

func TestQueryTimeseries_Success(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/druid/v2/datasources" {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode([]string{"rb_flow"})
			return
		}

		if r.URL.Path != "/druid/v2/" {
			t.Errorf("Unexpected path: %s", r.URL.Path)
		}

		var q druidTimeseriesQuery
		json.NewDecoder(r.Body).Decode(&q)
		if q.DataSource != "rb_flow" {
			t.Errorf("Unexpected dataSource: %s", q.DataSource)
		}

		resp := []map[string]interface{}{
			{
				"timestamp": "2026-07-21T00:00:00Z",
				"result": map[string]interface{}{
					"bytes": 5000.0,
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	client := NewClient(server.URL, false, false)
	alarm := AlarmWrapper("rb_flow", "bytes", []string{"1", "2"})

	val, found, err := client.QueryTimeseries(context.Background(), alarm, time.Now().Add(-5*time.Minute), time.Now())
	if err != nil {
		t.Fatalf("QueryTimeseries failed: %v", err)
	}

	if !found {
		t.Errorf("Expected result found=true")
	}
	if val != 5000.0 {
		t.Errorf("Expected 5000.0, got %f", val)
	}
}

func AlarmWrapper(productType, agg string, deviceIDs []string) *engine.Alarm {
	return &engine.Alarm{
		ProductType: productType,
		Aggregation: agg,
		DeviceIDs:   deviceIDs,
	}
}
