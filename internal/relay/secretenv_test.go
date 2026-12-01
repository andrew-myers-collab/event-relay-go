package relay

import (
	"encoding/json"
	"strings"
	"testing"
)

const demoEnvSecret = "demo-env-secret-not-real"

func TestSecretEnvResolvesFromEnvironment(t *testing.T) {
	t.Setenv("RELAY_TEST_SECRET_WMS", demoEnvSecret)
	p := writeFile(t, `{"targets":[{"name":"wms","url":"http://localhost:1/in","secret_env":"RELAY_TEST_SECRET_WMS"}]}`)
	got, err := LoadTargets(p)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Secret != demoEnvSecret || got[0].SecretEnv != "RELAY_TEST_SECRET_WMS" {
		t.Fatalf("targets = %+v", got)
	}
	// The resolved secret signs requests, and the admin view never shows it.
	r, err := New(Config{DataDir: t.TempDir(), Targets: got})
	if err != nil {
		t.Fatal(err)
	}
	st := r.Targets()
	b, _ := json.Marshal(st)
	if !st[0].Signed || strings.Contains(string(b), demoEnvSecret) {
		t.Errorf("admin targets = %s", b)
	}
}

func TestSecretEnvAndSecretTogetherIsError(t *testing.T) {
	t.Setenv("RELAY_TEST_SECRET_BOTH", demoEnvSecret)
	p := writeFile(t, `{"targets":[{"name":"wms","url":"http://localhost:1/in",
	  "secret":"demo-file-secret-not-real","secret_env":"RELAY_TEST_SECRET_BOTH"}]}`)
	_, err := LoadTargets(p)
	if err == nil || !strings.Contains(err.Error(), "not both") {
		t.Errorf("err = %v, want an error about both fields", err)
	}
}

func TestSecretEnvMissingVariableIsError(t *testing.T) {
	for name, setup := range map[string]func(){
		"unset": func() {},
		"empty": func() { t.Setenv("RELAY_TEST_SECRET_MISSING", "") },
	} {
		setup()
		p := writeFile(t, `{"targets":[{"name":"wms","url":"http://localhost:1/in","secret_env":"RELAY_TEST_SECRET_MISSING"}]}`)
		_, err := LoadTargets(p)
		if err == nil || !strings.Contains(err.Error(), "RELAY_TEST_SECRET_MISSING") {
			t.Errorf("%s: err = %v, want an error that names the variable", name, err)
		}
	}
}

func TestSecretEnvValueNotInErrorText(t *testing.T) {
	t.Setenv("RELAY_TEST_SECRET_LEAK", demoEnvSecret)
	files := map[string]string{
		"both fields": `{"targets":[{"name":"wms","url":"http://localhost:1/in",
		  "secret":"x","secret_env":"RELAY_TEST_SECRET_LEAK"}]}`,
		"second target missing": `{"targets":[
		  {"name":"wms","url":"http://localhost:1/in","secret_env":"RELAY_TEST_SECRET_LEAK"},
		  {"name":"billing","url":"http://localhost:2/in","secret_env":"RELAY_TEST_SECRET_NONE"}]}`,
		"unknown field after": `{"targets":[{"name":"wms","url":"http://localhost:1/in",
		  "secret_env":"RELAY_TEST_SECRET_LEAK","max_concurent":2}]}`,
	}
	for name, body := range files {
		_, err := LoadTargets(writeFile(t, body))
		if err == nil {
			t.Errorf("%s: no error", name)
			continue
		}
		if strings.Contains(err.Error(), demoEnvSecret) {
			t.Errorf("%s: error text holds the secret: %v", name, err)
		}
	}
}
