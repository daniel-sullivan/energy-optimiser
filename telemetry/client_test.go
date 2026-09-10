package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestQueryPowerPagesAndSkipsQuality(t *testing.T) {
	n := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n++
		if r.Header.Get("Authorization") != "Bearer secret" {
			t.Fatal("missing auth")
		}
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			_, _ = w.Write([]byte(`{"schema_version":1,"source_id":"ha-home","entity_id":"sensor.load","start":"2026-09-09T00:00:00Z","end":"2026-09-09T01:00:00Z","snapshot":"snap","items":[{"entity_id":"sensor.load","record_id":"r1","observed_at":"2026-09-09T00:00:00Z","state":"1","value":1,"quality":"numeric","unit":"W"},{"entity_id":"sensor.load","record_id":"r2","observed_at":"2026-09-09T00:01:00Z","state":"unknown","value":null,"quality":"unknown","unit":"W"}],"coverage":{"record_count":3,"first_record_at":"2026-09-09T00:00:00Z","last_record_at":"2026-09-09T00:02:00Z","assessment":"unknown","gaps":[]},"next_cursor":"c1"}`))
			return
		}
		_, _ = w.Write([]byte(`{"schema_version":1,"source_id":"ha-home","entity_id":"sensor.load","start":"2026-09-09T00:00:00Z","end":"2026-09-09T01:00:00Z","snapshot":"snap","items":[{"entity_id":"sensor.load","record_id":"r3","observed_at":"2026-09-09T00:02:00Z","state":"2","value":2,"quality":"numeric","unit":"W"}],"coverage":{"record_count":3,"first_record_at":"2026-09-09T00:00:00Z","last_record_at":"2026-09-09T00:02:00Z","assessment":"unknown","gaps":[]},"next_cursor":null}`))
	}))
	defer s.Close()
	c, err := New(Config{URL: s.URL, Token: "secret", SourceID: "ha-home", AllowPlainHTTP: true, PageSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.QueryPower(context.Background(), "sensor.load", time.Date(2026, 9, 9, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 9, 1, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || n != 2 {
		t.Fatalf("got %#v pages %d", got, n)
	}
}

func TestQueryRejectsUnitAndRedirect(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/other", http.StatusFound) }))
	defer s.Close()
	if c, err := New(Config{URL: s.URL, Token: "x", SourceID: "ha-home", AllowPlainHTTP: true}); err == nil {
		_, err = c.QueryPower(context.Background(), "sensor.x", time.Now().Add(-time.Hour), time.Now())
		if err == nil {
			t.Fatal("redirect accepted")
		}
	}
}

func TestNewRequiresTLSOrExplicitSource(t *testing.T) {
	if _, err := New(Config{URL: "http://example", SourceID: "ha-home"}); err == nil {
		t.Fatal("insecure URL accepted")
	}
	if _, err := New(Config{URL: "https://example"}); err == nil {
		t.Fatal("missing source accepted")
	}
}
