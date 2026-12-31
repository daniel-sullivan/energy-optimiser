// Package telemetry implements the authenticated native device-monitor contract.
package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	maxPage      = 5000
	maxPageBytes = 8 << 20
)

var errTransport = errors.New("native transport failure")

var entityPattern = regexp.MustCompile(`^[a-z0-9_]+\.[a-z0-9_]+$`)
var sourcePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`)

type Config struct {
	URL, Token, SourceID, WriterSourceID string
	AllowPlainHTTP                       bool
	PageSize                             int
}
type Sample struct {
	Time  time.Time
	Value float64
}
type Client struct {
	base, token, sourceID, writerID string
	pageSize                        int
	http                            *http.Client
	mu                              sync.Mutex
	coverage                        map[string]Coverage
}

func New(cfg Config) (*Client, error) {
	u, err := url.Parse(strings.TrimRight(cfg.URL, "/"))
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" {
		return nil, errors.New("invalid native endpoint: require root URL without credentials/query/fragment")
	}
	if strings.TrimSpace(cfg.Token) == "" || strings.ContainsAny(cfg.Token, "\r\n") {
		return nil, errors.New("native token is required")
	}
	if u.Scheme != "https" && (!cfg.AllowPlainHTTP || u.Scheme != "http") {
		return nil, errors.New("native endpoint must use HTTPS")
	}
	page := cfg.PageSize
	if page == 0 {
		page = 1000
	}
	if page < 1 || page > maxPage {
		return nil, errors.New("invalid native page size")
	}
	if !sourcePattern.MatchString(cfg.SourceID) || (cfg.WriterSourceID != "" && !sourcePattern.MatchString(cfg.WriterSourceID)) {
		return nil, errors.New("invalid native source ID")
	}
	return &Client{base: u.String(), token: cfg.Token, sourceID: cfg.SourceID, writerID: cfg.WriterSourceID, pageSize: page, coverage: map[string]Coverage{}, http: &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (c *Client) Close() error { c.http.CloseIdleConnections(); return nil }

type Gap struct {
	Start    time.Time `json:"start"`
	End      time.Time `json:"end"`
	Reason   string    `json:"reason"`
	ReportID string    `json:"report_id"`
}
type Coverage struct {
	RecordCount int64      `json:"record_count"`
	First       *time.Time `json:"first_record_at"`
	Last        *time.Time `json:"last_record_at"`
	Assessment  string     `json:"assessment"`
	Gaps        []Gap      `json:"gaps"`
}
type response struct {
	Schema   int       `json:"schema_version"`
	Source   string    `json:"source_id"`
	Entity   string    `json:"entity_id"`
	Start    time.Time `json:"start"`
	End      time.Time `json:"end"`
	Snapshot string    `json:"snapshot"`
	Items    []item    `json:"items"`
	Next     *string   `json:"next_cursor"`
	Coverage Coverage  `json:"coverage"`
}
type item struct {
	Entity   string    `json:"entity_id"`
	RecordID string    `json:"record_id"`
	Time     time.Time `json:"observed_at"`
	State    *string   `json:"state"`
	Value    *float64  `json:"value"`
	Quality  string    `json:"quality"`
	Unit     *string   `json:"unit"`
}

func (c *Client) Coverage() map[string]Coverage {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]Coverage, len(c.coverage))
	for k, v := range c.coverage {
		v.Gaps = append([]Gap(nil), v.Gaps...)
		out[k] = v
	}
	return out
}
func (c *Client) query(ctx context.Context, entity, unit string, from, to time.Time) ([]Sample, error) {
	if !entityPattern.MatchString(entity) || !from.Before(to) {
		return nil, errors.New("invalid history query")
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	for attempt := 0; attempt < 2; attempt++ {
		samples, err := c.querySnapshot(ctx, entity, unit, from, to)
		var api *APIError
		if errors.As(err, &api) && api.Status == 410 && attempt == 0 {
			continue
		}
		return samples, err
	}
	return nil, errors.New("history snapshot repeatedly expired")
}
func (c *Client) querySnapshot(ctx context.Context, entity, unit string, from, to time.Time) ([]Sample, error) {
	var all []Sample
	var cursor, snapshot string
	var previous time.Time
	var count int64
	var coverageRaw []byte
	seen := map[string]bool{}
	ids := map[string]bool{}
	for {
		if seen[cursor] {
			return nil, errors.New("history cursor cycle")
		}
		seen[cursor] = true
		q := url.Values{"source_id": {c.sourceID}, "entity_id": {entity}, "start": {from.UTC().Format(time.RFC3339Nano)}, "end": {to.UTC().Format(time.RFC3339Nano)}, "limit": {strconv.Itoa(c.pageSize)}}
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		raw, err := c.getHistory(ctx, "/api/v1/telemetry/series?"+q.Encode())
		if err != nil {
			return nil, err
		}
		var fields map[string]json.RawMessage
		if json.Unmarshal(raw, &fields) != nil {
			return nil, errors.New("invalid history JSON")
		}
		for _, key := range []string{"schema_version", "source_id", "entity_id", "start", "end", "snapshot", "items", "next_cursor", "coverage"} {
			if _, ok := fields[key]; !ok {
				return nil, fmt.Errorf("missing history field %s", key)
			}
		}
		var coverageFields map[string]json.RawMessage
		if json.Unmarshal(fields["coverage"], &coverageFields) != nil {
			return nil, errors.New("invalid history coverage")
		}
		for _, key := range []string{"record_count", "first_record_at", "last_record_at", "assessment", "gaps"} {
			if _, ok := coverageFields[key]; !ok {
				return nil, fmt.Errorf("missing history coverage field %s", key)
			}
		}
		if string(coverageFields["record_count"]) == "null" {
			return nil, errors.New("missing history record count")
		}
		var got response
		if json.Unmarshal(raw, &got) != nil {
			return nil, errors.New("invalid history response")
		}
		if got.Schema != 1 || got.Source != c.sourceID || got.Entity != entity || !got.Start.Equal(from) || !got.End.Equal(to) {
			return nil, errors.New("history response identity/window mismatch")
		}
		if got.Snapshot == "" || (snapshot != "" && got.Snapshot != snapshot) {
			return nil, errors.New("history snapshot mismatch")
		}
		snapshot = got.Snapshot
		cov, err := json.Marshal(got.Coverage)
		if err != nil {
			return nil, errors.New("invalid coverage")
		}
		if coverageRaw != nil && !bytes.Equal(cov, coverageRaw) {
			return nil, errors.New("history coverage changed across snapshot")
		}
		coverageRaw = cov
		if got.Coverage.RecordCount < 0 || (got.Coverage.Assessment != "unknown" && got.Coverage.Assessment != "partial" && got.Coverage.Assessment != "verified") || got.Items == nil || len(got.Items) > c.pageSize {
			return nil, errors.New("invalid history coverage/page size")
		}
		for _, v := range got.Items {
			if v.Entity != entity || v.RecordID == "" || ids[v.RecordID] || v.Time.Before(from) || !v.Time.Before(to) || (!previous.IsZero() && !v.Time.After(previous)) {
				return nil, errors.New("history item identity/order/window mismatch")
			}
			ids[v.RecordID] = true
			previous = v.Time
			count++
			switch v.Quality {
			case "unknown", "unavailable", "non_numeric", "removed":
				if v.Value != nil {
					return nil, errors.New("quality state has numeric value")
				}
				continue
			case "numeric":
			default:
				return nil, errors.New("unknown history quality")
			}
			if v.Value == nil || math.IsNaN(*v.Value) || math.IsInf(*v.Value, 0) {
				return nil, errors.New("invalid numeric history value")
			}
			if v.Unit == nil || *v.Unit != unit {
				return nil, fmt.Errorf("history unit mismatch: want %q", unit)
			}
			all = append(all, Sample{v.Time, *v.Value})
		}
		if got.Next == nil {
			if count != got.Coverage.RecordCount {
				return nil, errors.New("history truncated: count does not match snapshot")
			}
			c.mu.Lock()
			c.coverage[entity] = got.Coverage
			c.mu.Unlock()
			return all, nil
		}
		if *got.Next == "" || len(got.Items) == 0 || count >= got.Coverage.RecordCount {
			return nil, errors.New("invalid history continuation")
		}
		cursor = *got.Next
	}
}
func (c *Client) QueryPower(ctx context.Context, e string, f, t time.Time) ([]Sample, error) {
	return c.query(ctx, e, "W", f, t)
}
func (c *Client) QueryPercentage(ctx context.Context, e string, f, t time.Time) ([]Sample, error) {
	return c.query(ctx, e, "%", f, t)
}
func (c *Client) QueryTemperature(ctx context.Context, e string, f, t time.Time) ([]Sample, error) {
	return c.query(ctx, e, "°C", f, t)
}

type APIError struct {
	Status     int
	RetryAfter time.Duration
}

func (e *APIError) Error() string { return fmt.Sprintf("native API HTTP %d", e.Status) }
func (c *Client) request(ctx context.Context, method, path string, body []byte, maxBytes int) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(body))
	if err != nil {
		return nil, errors.New("invalid native request")
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	r, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errTransport
	}
	defer func() { _ = r.Body.Close() }()
	if r.StatusCode != http.StatusOK {
		return nil, &APIError{Status: r.StatusCode, RetryAfter: retryAfter(r.Header.Get("Retry-After"))}
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		return nil, errors.New("invalid native response content type")
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, int64(maxBytes)+1))
	if err != nil {
		return nil, errTransport
	}
	if len(raw) > maxBytes {
		return nil, errors.New("native response exceeds byte limit")
	}
	return raw, nil
}
func retryAfter(value string) time.Duration {
	var d time.Duration
	if seconds, err := strconv.ParseFloat(value, 64); err == nil && !math.IsNaN(seconds) {
		d = time.Duration(math.Min(3600, math.Max(0, seconds)) * float64(time.Second))
	} else if at, err := http.ParseTime(value); err == nil {
		d = time.Until(at)
	}
	if d < 0 {
		return 0
	}
	if d > time.Hour {
		return time.Hour
	}
	return d
}

func (c *Client) getHistory(ctx context.Context, path string) ([]byte, error) {
	for attempt := 0; ; attempt++ {
		raw, err := c.request(ctx, http.MethodGet, path, nil, maxPageBytes)
		if err == nil {
			return raw, nil
		}
		retry := errors.Is(err, errTransport)
		delay := time.Duration(1<<attempt) * 500 * time.Millisecond
		var api *APIError
		if errors.As(err, &api) {
			retry = api.Status == 429 || api.Status == 500 || api.Status == 502 || api.Status == 503 || api.Status == 504
			delay = max(delay, api.RetryAfter)
		}
		if !retry || attempt >= 2 {
			return nil, err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}
