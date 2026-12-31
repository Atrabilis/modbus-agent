package internal

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestUnknownKeys(t *testing.T) {
	const config = `
plant: site
sorce: typo
devices:
  - device:
      name: logger
      tags: {any_name: is valid}
      healthcheck: &probes
        succes_policy: all
        probes: [{word: 1}]
      slaves:
        - &first
          slave_id: 1
          modbus_registers:
            - {register: 1, gian: 0.1, flags: {module: 1}}
        - <<: *first
          slave_id: 2
          slaveid: 2
  - device:
      healthcheck: *probes
other: {outputs: [{schema: public, tabel: x}]}
`
	type inline struct {
		Schema string `yaml:"schema"`
	}
	type output struct {
		inline `yaml:",inline"`
		Table  string `yaml:"table"`
	}
	type second struct {
		Other struct {
			Outputs []output `yaml:"outputs"`
		} `yaml:"other"`
	}
	path := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := UnknownKeys(path, Devices{}, second{})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		`line 3: unknown key "sorce" at the top level; it is ignored`,
		`line 9: unknown key "succes_policy" in "healthcheck"; it is ignored`,
		`line 10: unknown key "word" in "probes"; it is ignored`,
		`line 15: unknown key "gian" in "modbus_registers"; it is ignored`,
		`line 15: unknown key "module" in "flags"; it is ignored`,
		`line 18: unknown key "slaveid" in "slaves"; it is ignored`,
		`line 21: unknown key "tabel" in "outputs"; it is ignored`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("got  %q\nwant %q", got, want)
	}
}

func TestValidateDeviceReportsUnknownHealthcheckValues(t *testing.T) {
	dev := Device{IP: "192.0.2.10", Healthcheck: &HealthcheckConfig{OnFail: "fail-run", SuccessPolicy: "al"}}
	if got := ValidateDevice(dev); len(got) != 2 {
		t.Errorf("got %q, want one problem for on_fail and one for success_policy", got)
	}
	dev.Healthcheck = &HealthcheckConfig{OnFail: "fail_run", SuccessPolicy: "all"}
	if got := ValidateDevice(dev); len(got) != 0 {
		t.Errorf("got %q, want none", got)
	}
}
