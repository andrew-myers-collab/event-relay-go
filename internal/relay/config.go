package relay

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"time"
)

// Duration is a time.Duration that reads from JSON as a string such as "30s".
type Duration time.Duration

// MarshalJSON writes the duration as a string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// UnmarshalJSON reads a string such as "250ms".
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return errors.New(`duration must be a string such as "30s"`)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// defaultBreakerCooldown applies when a target sets breaker_failures only.
const defaultBreakerCooldown = 30 * time.Second

var eventPattern = regexp.MustCompile(`^(\*|[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*(\.\*)?)$`)

// LoadTargets reads targets from a JSON file shaped like
//
//	{"targets": [{"name": "wms", "url": "http://host/in", "secret": "...",
//	  "event_types": ["shipment.*"], "max_concurrent": 2, "rate_per_sec": 10,
//	  "burst": 5, "breaker_failures": 5, "breaker_cooldown": "30s"}]}
//
// Only name and url are required. An unknown field is an error, so a typo
// does not turn a limit off by accident. New checks the values.
func LoadTargets(path string) ([]Target, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	var file struct {
		Targets []Target `json:"targets"`
	}
	if err := dec.Decode(&file); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("%s: unexpected data after the JSON object", path)
	}
	return file.Targets, nil
}

// validateTarget checks the optional settings of a target.
func validateTarget(t Target) error {
	for _, p := range t.EventTypes {
		if !eventPattern.MatchString(p) {
			return fmt.Errorf("target %s: bad event type pattern %q (use a.b, a.* or *)", t.Name, p)
		}
	}
	switch {
	case t.MaxConcurrent < 0:
		return fmt.Errorf("target %s: max_concurrent must not be negative", t.Name)
	case t.RatePerSec < 0 || t.Burst < 0:
		return fmt.Errorf("target %s: rate_per_sec and burst must not be negative", t.Name)
	case t.Burst > 0 && t.RatePerSec == 0:
		return fmt.Errorf("target %s: burst needs rate_per_sec", t.Name)
	case t.BreakerFailures < 0 || t.BreakerCooldown < 0:
		return fmt.Errorf("target %s: breaker settings must not be negative", t.Name)
	case t.BreakerCooldown > 0 && t.BreakerFailures == 0:
		return fmt.Errorf("target %s: breaker_cooldown needs breaker_failures", t.Name)
	}
	return nil
}

// matchEvent reports whether an event type passes a target's routing rules.
// No rules means every event. A rule is an exact type, a prefix such as
// "shipment.*", or "*".
func matchEvent(rules []string, eventType string) bool {
	if len(rules) == 0 {
		return true
	}
	for _, p := range rules {
		switch {
		case p == "*" || p == eventType:
			return true
		case strings.HasSuffix(p, ".*") && strings.HasPrefix(eventType, strings.TrimSuffix(p, "*")):
			return true
		}
	}
	return false
}

// eventTypeOf returns the event_type string of a payload, or "" if there is none.
func eventTypeOf(payload []byte) string {
	var p struct {
		EventType string `json:"event_type"`
	}
	json.Unmarshal(payload, &p) // a payload without a string type routes as ""
	return p.EventType
}
