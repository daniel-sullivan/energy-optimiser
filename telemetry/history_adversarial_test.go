package telemetry

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHistoryBeyondTenThousandRecords(t *testing.T) {
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := from.Add(time.Hour)
	pages := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pages++
		offset, _ := strconv.Atoi(r.URL.Query().Get("cursor"))
		limit := 5000
		out := response{Schema: 1, Source: "ha-home", Entity: "sensor.x", Start: from, End: to, Snapshot: "immutable", Items: []item{}, Coverage: Coverage{RecordCount: 11001, Assessment: "unknown", Gaps: []Gap{}}}
		for i := offset; i < min(offset+limit, 11001); i++ {
			v := float64(i)
			unit := "W"
			out.Items = append(out.Items, item{Entity: "sensor.x", RecordID: strconv.Itoa(i + 1), Time: from.Add(time.Duration(i) * time.Millisecond), Value: &v, Quality: "numeric", Unit: &unit})
		}
		if offset+limit < 11001 {
			next := strconv.Itoa(offset + limit)
			out.Next = &next
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}))
	defer server.Close()
	client, err := New(Config{URL: server.URL, Token: "fixture", SourceID: "ha-home", AllowPlainHTTP: true, PageSize: 5000})
	require.NoError(t, err)
	samples, err := client.QueryPower(context.Background(), "sensor.x", from, to)
	require.NoError(t, err)
	require.Len(t, samples, 11001)
	require.Equal(t, 3, pages)
	require.EqualValues(t, 11001, client.Coverage()["sensor.x"].RecordCount)
}
func TestHistoryRejectsTruncationQualityWindowAndDuplicateIdentity(t *testing.T) {
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := from.Add(time.Hour)
	for _, mode := range []string{"truncated", "quality_window", "duplicate", "unit", "missing_cursor", "missing_coverage", "missing_count"} {
		t.Run(mode, func(t *testing.T) {
			v := 1.
			unit := "W"
			out := response{Schema: 1, Source: "ha-home", Entity: "sensor.x", Start: from, End: to, Snapshot: "immutable", Items: []item{{Entity: "sensor.x", RecordID: "1", Time: from, Value: &v, Quality: "numeric", Unit: &unit}}, Coverage: Coverage{RecordCount: 1, Assessment: "unknown", Gaps: []Gap{}}}
			switch mode {
			case "truncated":
				out.Coverage.RecordCount = 2
			case "quality_window":
				out.Items[0].Quality = "unknown"
				out.Items[0].Value = nil
				out.Items[0].Time = to
			case "duplicate":
				duplicate := out.Items[0]
				duplicate.Time = from.Add(time.Second)
				out.Items = append(out.Items, duplicate)
				out.Coverage.RecordCount = 2
			case "unit":
				unit = "kW"
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				raw, _ := json.Marshal(out)
				var fields map[string]json.RawMessage
				_ = json.Unmarshal(raw, &fields)
				if mode == "missing_cursor" {
					delete(fields, "next_cursor")
				}
				if mode == "missing_count" {
					var cov map[string]json.RawMessage
					_ = json.Unmarshal(fields["coverage"], &cov)
					delete(cov, "record_count")
					fields["coverage"], _ = json.Marshal(cov)
				}
				if mode == "missing_coverage" {
					delete(fields, "coverage")
				}
				_ = json.NewEncoder(w).Encode(fields)
			}))
			defer server.Close()
			client, err := New(Config{URL: server.URL, Token: "fixture", SourceID: "ha-home", AllowPlainHTTP: true})
			require.NoError(t, err)
			samples, err := client.QueryPower(context.Background(), "sensor.x", from, to)
			require.Error(t, err)
			require.Nil(t, samples)
		})
	}
}
