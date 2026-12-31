package main

import (
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/atrabilis/modbus-agent/internal"
	"github.com/atrabilis/modbus-agent/storage"
)

// Every key of the configuration file must be in docs/configuration.md.
func TestConfigurationKeysAreDocumented(t *testing.T) {
	doc, err := os.ReadFile("../docs/configuration.md")
	if err != nil {
		t.Fatal(err)
	}
	keys := map[string]bool{}
	collectKeys(reflect.TypeOf(internal.Devices{}), keys)
	collectKeys(reflect.TypeOf(storage.FileConfig{}), keys)
	for key := range keys {
		if !strings.Contains(string(doc), "`"+key+"`") {
			t.Errorf("key %q is not in docs/configuration.md", key)
		}
	}
}

func collectKeys(t reflect.Type, keys map[string]bool) {
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map:
		collectKeys(t.Elem(), keys)
	case reflect.Struct:
		for i := range t.NumField() {
			f := t.Field(i)
			if name, _, _ := strings.Cut(f.Tag.Get("yaml"), ","); name != "" {
				keys[name] = true
			}
			collectKeys(f.Type, keys)
		}
	}
}
