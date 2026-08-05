package client

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"redborder-alarm-engine/engine"
)

func TestFetchDueAlarms(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/internal/alarms/due" {
			t.Errorf("Unexpected path: %s", r.URL.Path)
		}
		if r.Header.Get("X-Internal-Token") != "test-token" {
			t.Errorf("Unexpected token: %s", r.Header.Get("X-Internal-Token"))
		}

		alarms := []*engine.Alarm{
			{ID: 10, Name: "Test Alarm", ProductType: "rb_flow"},
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(alarms)
	}))
	defer server.Close()

	client := NewWebUIClient(server.URL, "test-token", false)
	alarms, err := client.FetchDueAlarms()
	if err != nil {
		t.Fatalf("FetchDueAlarms failed: %v", err)
	}

	if len(alarms) != 1 || alarms[0].ID != 10 {
		t.Errorf("Unexpected alarms returned: %+v", alarms)
	}
}

func TestPushResults(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/internal/alarms/results" {
			t.Errorf("Unexpected path: %s", r.URL.Path)
		}
		if r.Header.Get("X-Internal-Token") != "test-token" {
			t.Errorf("Unexpected token: %s", r.Header.Get("X-Internal-Token"))
		}

		var body map[string][]engine.ResultPayload
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("Failed to decode body: %v", err)
		}

		results := body["results"]
		if len(results) != 1 || results[0].AlarmID != 10 {
			t.Errorf("Unexpected results received: %+v", results)
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok","processed":1}`))
	}))
	defer server.Close()

	client := NewWebUIClient(server.URL, "test-token", false)
	val := 42.0
	payload := []engine.ResultPayload{
		{
			AlarmID:   10,
			Fired:     true,
			Value:     &val,
			Where:     "upper",
			StartTime: time.Now(),
			EndTime:   time.Now(),
		},
	}

	err := client.PushResults(payload)
	if err != nil {
		t.Fatalf("PushResults failed: %v", err)
	}
}
