package druid

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"redborder-alarm-engine/engine"
	"redborder-alarm-engine/ipc"
	"redborder-alarm-engine/logger"
)

type freshnessCacheEntry struct {
	healthy   bool
	err       error
	timestamp time.Time
}

type Client struct {
	endpoint         string
	overlordEndpoint string
	httpClient       *http.Client
	verbose          bool
	cacheMu          sync.Mutex
	freshnessCache   map[string]freshnessCacheEntry
}

func NewClient(endpoint string, insecure bool, verbose bool) *Client {
	overlordEP := strings.Replace(endpoint, ":8082", ":8081", 1)
	return &Client{
		endpoint:         endpoint,
		overlordEndpoint: overlordEP,
		verbose:          verbose,
		freshnessCache:   make(map[string]freshnessCacheEntry),
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				MaxIdleConnsPerHost: 100,
				MaxConnsPerHost:     200,
				IdleConnTimeout:     90 * time.Second,
				TLSClientConfig: &tls.Config{
					InsecureSkipVerify: insecure,
				},
			},
		},
	}
}

func (c *Client) CheckDatasourceFreshness(ctx context.Context, baseDS string) (bool, error) {
	healthReq, err := http.NewRequestWithContext(ctx, "GET", c.endpoint+"/status/health", nil)
	if err != nil {
		return false, err
	}
	healthResp, err := c.httpClient.Do(healthReq)
	if err != nil {
		return false, err
	}
	defer healthResp.Body.Close()

	if healthResp.StatusCode != http.StatusOK {
		return false, nil
	}
	return true, nil
}

type druidTimeseriesQuery struct {
	QueryType        string                   `json:"queryType"`
	DataSource       string                   `json:"dataSource"`
	Granularity      string                   `json:"granularity"`
	Intervals        []string                 `json:"intervals"`
	Aggregations     []map[string]interface{} `json:"aggregations"`
	PostAggregations []map[string]interface{} `json:"postAggregations,omitempty"`
	Filter           map[string]interface{}   `json:"filter,omitempty"`
}

func (c *Client) QueryTimeseries(ctx context.Context, alarm *engine.Alarm, start, end time.Time) (float64, bool, error) {
	intervalStr := fmt.Sprintf("%s/%s", start.Format(time.RFC3339), end.Format(time.RFC3339))

	baseDS := alarm.ProductType
	if baseDS != "" && !strings.HasPrefix(baseDS, "rb_") {
		baseDS = "rb_" + baseDS
	}

	var dataSources []string
	if alarm.Datasource != "" {
		dataSources = []string{alarm.Datasource}
	} else {
		if alarm.SensorUUID != "" {
			dataSources = append(dataSources, fmt.Sprintf("%s_%s", baseDS, alarm.SensorUUID))
		}
		if baseDS != "" {
			dataSources = append(dataSources, baseDS)
		}
	}

	var lastErr error
	for _, ds := range dataSources {
		var aggregations []map[string]interface{}
		var postAggregations []map[string]interface{}

		if len(alarm.Aggregations) > 0 {
			aggregations = alarm.Aggregations
			postAggregations = alarm.PostAggregations
		} else {
			// fallback if aggregations were not provided in alarm payload
			logger.Warn("[Druid Warning] Alarm #%d (%s) did not receive aggregations spec from WebUI, falling back to default doubleSum on '%s'", alarm.ID, alarm.Name, alarm.Aggregation)
			aggregations = []map[string]interface{}{
				{
					"type":      "doubleSum",
					"name":      alarm.Aggregation,
					"fieldName": alarm.Aggregation,
				},
			}
		}

		query := druidTimeseriesQuery{
			QueryType:        "timeseries",
			DataSource:       ds,
			Granularity:      "all",
			Intervals:        []string{intervalStr},
			Aggregations:     aggregations,
			PostAggregations: postAggregations,
		}

		filter := buildDruidFilter(alarm)
		if filter != nil {
			query.Filter = filter
		}

		bodyBytes, err := json.Marshal(query)
		if err != nil {
			return 0, false, err
		}

		logger.Debug("[Druid Query] Alarm #%d | DataSource: %s | Endpoint: %s/druid/v2/ | Payload: %s", alarm.ID, ds, c.endpoint, string(bodyBytes))

		req, err := http.NewRequestWithContext(ctx, "POST", c.endpoint+"/druid/v2/", bytes.NewReader(bodyBytes))
		if err != nil {
			logger.Error("[Druid Error] Alarm #%d (%s) | DataSource: %s | Failed to build HTTP request: %v", alarm.ID, alarm.Name, ds, err)
			return 0, false, err
		}
		req.Header.Set("Content-Type", "application/json")

		ipc.RecordDruidQuery()
		resp, err := c.httpClient.Do(req)
		if err != nil {
			logger.Error("[Druid Error] Alarm #%d (%s) | DataSource: %s | Druid query failed: %v", alarm.ID, alarm.Name, ds, err)
			lastErr = err
			continue
		}

		respBytes, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			logger.Error("[Druid Error] Alarm #%d (%s) | DataSource: %s | Failed to read response body: %v", alarm.ID, alarm.Name, ds, err)
			lastErr = err
			continue
		}

		logger.Debug("[Druid Response] Alarm #%d | DataSource: %s | Status: %d | Body: %s", alarm.ID, ds, resp.StatusCode, string(respBytes))

		if resp.StatusCode != http.StatusOK {
			logger.Error("[Druid Error] Alarm #%d (%s) | DataSource: %s | Broker returned HTTP %d: %s", alarm.ID, alarm.Name, ds, resp.StatusCode, string(respBytes))
			lastErr = fmt.Errorf("druid HTTP error %d", resp.StatusCode)
			continue
		}

		var druidResult []struct {
			Result map[string]interface{} `json:"result"`
		}

		if err := json.Unmarshal(respBytes, &druidResult); err != nil || len(druidResult) == 0 {
			continue
		}

		var floatVal float64
		var foundVal bool

		// dynamic key lookup sequence:
		// 1. post-aggregations output names
		// 2. alarm.Aggregation
		// 3. first aggregation name
		// 4. any numeric key in result map
		var keysToCheck []string
		for _, pa := range postAggregations {
			if name, ok := pa["name"].(string); ok && name != "" {
				keysToCheck = append(keysToCheck, name)
			}
		}
		if alarm.Aggregation != "" {
			keysToCheck = append(keysToCheck, alarm.Aggregation)
		}
		for _, ag := range aggregations {
			if name, ok := ag["name"].(string); ok && name != "" {
				keysToCheck = append(keysToCheck, name)
			}
		}

		resMap := druidResult[0].Result
		for _, k := range keysToCheck {
			if val, exists := resMap[k]; exists && val != nil {
				switch v := val.(type) {
				case float64:
					floatVal = v
					foundVal = true
				case int64:
					floatVal = float64(v)
					foundVal = true
				case int:
					floatVal = float64(v)
					foundVal = true
				}
				if foundVal {
					break
				}
			}
		}

		if !foundVal {
			for _, val := range resMap {
				if val != nil {
					switch v := val.(type) {
					case float64:
						floatVal = v
						foundVal = true
					case int64:
						floatVal = float64(v)
						foundVal = true
					case int:
						floatVal = float64(v)
						foundVal = true
					}
					if foundVal {
						break
					}
				}
			}
		}

		if foundVal {
			return floatVal, true, nil
		}
	}

	return 0, false, lastErr
}

func (c *Client) fetchMatchingDataSources(ctx context.Context, baseDS string) []string {
	req, err := http.NewRequestWithContext(ctx, "GET", c.endpoint+"/druid/v2/datasources", nil)
	if err != nil {
		return nil
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil
	}

	var allDS []string
	if err := json.NewDecoder(resp.Body).Decode(&allDS); err != nil {
		return nil
	}

	var matching []string
	prefix := baseDS + "_"
	for _, ds := range allDS {
		if ds == baseDS || strings.HasPrefix(ds, prefix) {
			matching = append(matching, ds)
		}
	}
	return matching
}

func buildDruidFilter(alarm *engine.Alarm) map[string]interface{} {
	var filters []map[string]interface{}

	if len(alarm.DeviceIDs) > 0 {
		filters = append(filters, map[string]interface{}{
			"type":      "in",
			"dimension": "device_id",
			"values":    alarm.DeviceIDs,
		})
	}

	if alarm.Condition != "" {
		var condMap map[string]struct {
			Column   string      `json:"column"`
			Operator string      `json:"operator"`
			Value    interface{} `json:"value"`
		}

		if err := json.Unmarshal([]byte(alarm.Condition), &condMap); err == nil && len(condMap) > 0 {
			for _, item := range condMap {
				if item.Column == "" {
					continue
				}

				// Flow events do not have a monitor dimension
				if (alarm.ProductType == "flow" || alarm.ProductType == "rb_flow") && (item.Column == "monitor" || item.Column == "monitor_tab") {
					continue
				}

				col := item.Column
				if col == "monitor_tab" {
					col = "monitor"
				}

				var vals []string
				switch v := item.Value.(type) {
				case []interface{}:
					for _, val := range v {
						if s, ok := val.(string); ok {
							vals = append(vals, s)
						} else {
							vals = append(vals, fmt.Sprintf("%v", val))
						}
					}
				case string:
					vals = []string{v}
				default:
					if v != nil {
						vals = []string{fmt.Sprintf("%v", v)}
					}
				}

				if len(vals) == 0 {
					continue
				}

				var f map[string]interface{}
				if len(vals) == 1 {
					f = map[string]interface{}{
						"type":      "selector",
						"dimension": col,
						"value":     vals[0],
					}
				} else {
					f = map[string]interface{}{
						"type":      "in",
						"dimension": col,
						"values":    vals,
					}
				}

				if item.Operator == "is_not" || item.Operator == "not" {
					f = map[string]interface{}{
						"type":  "not",
						"field": f,
					}
				}
				filters = append(filters, f)
			}
		}
	}

	if (alarm.ProductType == "monitor" || alarm.ProductType == "rb_monitor") && alarm.MonitorTab != "" {
		alreadyFiltered := false
		for _, f := range filters {
			if dim, ok := f["dimension"].(string); ok && dim == "monitor" {
				alreadyFiltered = true
				break
			}
		}
		if !alreadyFiltered {
			filters = append(filters, map[string]interface{}{
				"type":      "selector",
				"dimension": "monitor",
				"value":     alarm.MonitorTab,
			})
		}
	}

	if len(filters) == 0 {
		return nil
	}
	if len(filters) == 1 {
		return filters[0]
	}

	return map[string]interface{}{
		"type":   "and",
		"fields": filters,
	}
}
