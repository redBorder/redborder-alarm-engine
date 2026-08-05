package client

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"redborder-alarm-engine/engine"
)

type WebUIClient struct {
	baseURL    string
	apiToken   string
	httpClient *http.Client
}

func NewWebUIClient(baseURL, apiToken string, insecure bool) *WebUIClient {
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: insecure,
		},
	}
	return &WebUIClient{
		baseURL:  baseURL,
		apiToken: apiToken,
		httpClient: &http.Client{
			Timeout:   30 * time.Second,
			Transport: tr,
		},
	}
}

func (w *WebUIClient) FetchDueAlarms() ([]*engine.Alarm, error) {
	url := fmt.Sprintf("%s/api/v1/internal/alarms/due", w.baseURL)
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-Internal-Token", w.apiToken)

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("webui GET due returned %s", formatHTTPError(resp.StatusCode))
	}

	var alarms []*engine.Alarm
	if err := json.NewDecoder(resp.Body).Decode(&alarms); err != nil {
		return nil, err
	}

	return alarms, nil
}

func (w *WebUIClient) PushResults(results []engine.ResultPayload) error {
	url := fmt.Sprintf("%s/api/v1/internal/alarms/results", w.baseURL)
	payload := map[string]interface{}{
		"results": results,
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	req, err := http.NewRequest("POST", url, bytes.NewReader(bodyBytes))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Internal-Token", w.apiToken)

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("webui POST results returned %s", formatHTTPError(resp.StatusCode))
	}

	return nil
}

func formatHTTPError(status int) string {
	statusText := http.StatusText(status)
	if statusText == "" {
		statusText = "Unknown Status"
	}
	return fmt.Sprintf("HTTP %d (%s)", status, statusText)
}
