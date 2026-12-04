package relay

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

// routeRelay returns a relay that is not started, with one target that
// takes shipment.* and one that takes every event.
func routeRelay(t *testing.T, field string) *Relay {
	t.Helper()
	return newRelay(t, t.TempDir(), nil, func(c *Config) {
		c.EventTypeField = field
		c.Targets = []Target{
			{Name: "all", URL: "http://localhost:1/in"},
			{Name: "ship", URL: "http://localhost:2/in", EventTypes: []string{"shipment.*"}},
		}
	})
}

func checkRoute(t *testing.T, r *Relay, body string, want ...string) {
	t.Helper()
	if got := r.route([]byte(body)); !reflect.DeepEqual(got, want) {
		t.Errorf("route(%s) = %v, want %v", body, got, want)
	}
}

func TestRouteOnNestedField(t *testing.T) {
	r := routeRelay(t, "meta.type")
	checkRoute(t, r, `{"meta":{"type":"shipment.created"}}`, "all", "ship")
	checkRoute(t, r, `{"a":1,"meta":{"source":"WH-DEMO-01","type":"shipment.packed"}}`, "all", "ship")
	// With a nested field set, the top-level event_type is not read.
	checkRoute(t, r, `{"event_type":"shipment.created","meta":{"type":"inventory.adjusted"}}`, "all")

	// The API answer counts the targets by the nested field.
	api := httptest.NewServer(r.Handler())
	t.Cleanup(api.Close)
	code, _, b := send(t, http.MethodPost, api.URL+"/events", "", `{"event_id":"DEMO-NEST-1","meta":{"type":"shipment.created"}}`)
	var resp struct {
		Targets int `json:"targets"`
	}
	json.Unmarshal([]byte(b), &resp)
	if code != 202 || resp.Targets != 2 {
		t.Errorf("POST /events: %d %s, want 202 and 2 targets", code, b)
	}

	// The config file carries the field; the old shape still loads.
	fc, err := LoadConfig(writeFile(t, `{"event_type_field":"meta.type","targets":[{"name":"wms","url":"http://localhost:1/in"}]}`))
	if err != nil || fc.EventTypeField != "meta.type" || len(fc.Targets) != 1 {
		t.Errorf("LoadConfig = %+v, %v", fc, err)
	}
	fc, err = LoadConfig(writeFile(t, `{"targets":[{"name":"wms","url":"http://localhost:1/in"}]}`))
	if err != nil || fc.EventTypeField != "" || len(fc.Targets) != 1 {
		t.Errorf("old shape: LoadConfig = %+v, %v", fc, err)
	}
	if _, err := LoadTargets(writeFile(t, `{"event_type_field":"meta.type","targets":[]}`)); err != nil {
		t.Errorf("LoadTargets with event_type_field: %v", err)
	}
}

func TestRouteMissingNestedPathIsNoType(t *testing.T) {
	r := routeRelay(t, "meta.type")
	for _, body := range []string{
		`{}`,
		`{"meta":{}}`,
		`{"meta":null}`,
		`{"meta":"shipment.created"}`,
		`{"meta":["shipment.created"]}`,
		`{"meta":{"kind":"shipment.created"}}`,
		`not json`,
	} {
		checkRoute(t, r, body, "all")
	}
	// A bad path is a config error.
	for _, field := range []string{".type", "meta.", "meta..type"} {
		if _, err := New(Config{DataDir: t.TempDir(), EventTypeField: field,
			Targets: []Target{{Name: "wms", URL: "http://localhost:1/in"}}}); err == nil {
			t.Errorf("field %q: no error", field)
		}
	}
}

func TestRouteNestedNonStringIsNoType(t *testing.T) {
	r := routeRelay(t, "meta.type")
	for _, body := range []string{
		`{"meta":{"type":7}}`,
		`{"meta":{"type":true}}`,
		`{"meta":{"type":null}}`,
		`{"meta":{"type":["shipment.created"]}}`,
		`{"meta":{"type":{"name":"shipment.created"}}}`,
	} {
		checkRoute(t, r, body, "all")
	}
}

func TestRouteDefaultFieldUnchanged(t *testing.T) {
	r := routeRelay(t, "")
	if r.cfg.EventTypeField != "event_type" {
		t.Errorf("default field = %q", r.cfg.EventTypeField)
	}
	checkRoute(t, r, `{"event_type":"shipment.created"}`, "all", "ship")
	checkRoute(t, r, `{"meta":{"type":"shipment.created"}}`, "all")
	checkRoute(t, r, `{"event_type":7}`, "all")
	// The explicit default path gives the same answer as the old code.
	for _, body := range []string{`{"event_type":"a.b"}`, `{"event_type":7}`, `{"other":1}`, `not json`, `{"Event_Type":"a.b"}`} {
		if got, want := eventTypeAt([]byte(body), "event_type"), eventTypeOf([]byte(body)); got != want {
			t.Errorf("eventTypeAt(%s) = %q, eventTypeOf = %q", body, got, want)
		}
	}
}
