package relay

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestMatchEvent(t *testing.T) {
	cases := []struct {
		rules []string
		typ   string
		want  bool
	}{
		{nil, "shipment.created", true},
		{nil, "", true},
		{[]string{"*"}, "anything", true},
		{[]string{"*"}, "", true},
		{[]string{"shipment.created"}, "shipment.created", true},
		{[]string{"shipment.created"}, "shipment.shipped", false},
		{[]string{"shipment.*"}, "shipment.created", true},
		{[]string{"shipment.*"}, "shipment.created.late", true},
		{[]string{"shipment.*"}, "shipment", false},
		{[]string{"shipment.*"}, "shipments.created", false},
		{[]string{"shipment.*"}, "", false},
		{[]string{"inventory.*", "shipment.packed"}, "shipment.packed", true},
		{[]string{"inventory.*", "shipment.packed"}, "shipment.shipped", false},
	}
	for _, c := range cases {
		if got := matchEvent(c.rules, c.typ); got != c.want {
			t.Errorf("matchEvent(%v, %q) = %v, want %v", c.rules, c.typ, got, c.want)
		}
	}
}

func TestEventTypeOf(t *testing.T) {
	cases := map[string]string{
		`{"event_type":"a.b"}`:   "a.b",
		`{"event_type":7}`:       "",
		`{"other":1}`:            "",
		`not json`:               "",
		`{"event_type":"a","x"}`: "", // broken JSON
	}
	for in, want := range cases {
		if got := eventTypeOf([]byte(in)); got != want {
			t.Errorf("eventTypeOf(%s) = %q, want %q", in, got, want)
		}
	}
}

func writeFile(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "targets.json")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadTargets(t *testing.T) {
	p := writeFile(t, `{"targets": [
	  {"name": "wms", "url": "http://localhost:1/in", "secret": "demo-secret-not-real",
	   "event_types": ["shipment.*"], "max_concurrent": 2, "rate_per_sec": 10.5, "burst": 5,
	   "breaker_failures": 3, "breaker_cooldown": "250ms"},
	  {"name": "billing", "url": "http://localhost:2/in"}
	]}`)
	got, err := LoadTargets(p)
	if err != nil {
		t.Fatal(err)
	}
	want := []Target{
		{Name: "wms", URL: "http://localhost:1/in", Secret: "demo-secret-not-real",
			EventTypes: []string{"shipment.*"}, MaxConcurrent: 2, RatePerSec: 10.5, Burst: 5,
			BreakerFailures: 3, BreakerCooldown: Duration(250 * time.Millisecond)},
		{Name: "billing", URL: "http://localhost:2/in"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %+v\nwant %+v", got, want)
	}
}

func TestLoadTargetsRejectsBadFiles(t *testing.T) {
	cases := map[string]string{
		"unknown field":       `{"targets":[{"name":"a","url":"http://h/","max_concurent":2}]}`,
		"unknown top field":   `{"target":[]}`,
		"duration not text":   `{"targets":[{"name":"a","url":"http://h/","breaker_cooldown":250}]}`,
		"duration not parsed": `{"targets":[{"name":"a","url":"http://h/","breaker_cooldown":"soon"}]}`,
		"wrong type":          `{"targets":[{"name":"a","url":"http://h/","max_concurrent":"two"}]}`,
		"trailing data":       `{"targets":[]} {"targets":[]}`,
		"not json":            `targets: []`,
	}
	for name, body := range cases {
		if _, err := LoadTargets(writeFile(t, body)); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if _, err := LoadTargets(filepath.Join(t.TempDir(), "missing.json")); err == nil {
		t.Error("missing file: no error")
	}
	// The error for a typo names the field.
	_, err := LoadTargets(writeFile(t, cases["unknown field"]))
	if err == nil || !strings.Contains(err.Error(), "max_concurent") {
		t.Errorf("error does not name the field: %v", err)
	}
}

func TestNewChecksTargetSettings(t *testing.T) {
	base := Target{Name: "wms", URL: "http://localhost:1/in"}
	bad := map[string]func(*Target){
		"pattern with space":      func(t *Target) { t.EventTypes = []string{"ship ment"} },
		"wildcard in the middle":  func(t *Target) { t.EventTypes = []string{"shipment.*.x"} },
		"empty pattern":           func(t *Target) { t.EventTypes = []string{""} },
		"negative concurrency":    func(t *Target) { t.MaxConcurrent = -1 },
		"negative rate":           func(t *Target) { t.RatePerSec = -1 },
		"burst without rate":      func(t *Target) { t.Burst = 3 },
		"negative breaker":        func(t *Target) { t.BreakerFailures = -1 },
		"cooldown without limit":  func(t *Target) { t.BreakerCooldown = Duration(time.Second) },
		"negative cooldown":       func(t *Target) { t.BreakerFailures = 1; t.BreakerCooldown = -1 },
		"negative burst with run": func(t *Target) { t.RatePerSec = 1; t.Burst = -1 },
	}
	for name, mutate := range bad {
		tg := base
		mutate(&tg)
		if _, err := New(Config{DataDir: t.TempDir(), Targets: []Target{tg}}); err == nil {
			t.Errorf("%s: no error", name)
		}
	}

	good := base
	good.EventTypes = []string{"*", "shipment.*", "inventory.adjusted"}
	good.MaxConcurrent, good.RatePerSec = 2, 2.5
	good.BreakerFailures = 3
	r, err := New(Config{DataDir: t.TempDir(), Targets: []Target{good}})
	if err != nil {
		t.Fatal(err)
	}
	st := r.Targets()[0]
	if st.Burst != 3 || st.Breaker != "closed" {
		t.Errorf("defaults not applied: %+v", st)
	}
	if got := r.targets["wms"].br.cooldown; got != defaultBreakerCooldown {
		t.Errorf("cooldown = %v, want the default", got)
	}
}
