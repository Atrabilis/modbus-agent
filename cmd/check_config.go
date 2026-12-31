package main

import (
	"fmt"
	"io"
	"os"

	"github.com/atrabilis/modbus-agent/internal"
	"github.com/atrabilis/modbus-agent/storage"
	"github.com/atrabilis/modbus-agent/storage/postgres"
	"github.com/atrabilis/modbus-agent/storage/postgres_readings"
	"github.com/atrabilis/modbus-agent/storage/postgres_shadow"
)

// runCheckConfig validates the configuration at path and returns the process
// exit status: 0 when the run would start and every register can be decoded,
// 1 otherwise.
func runCheckConfig(path string) int {
	return validateConfigFile(path, os.Stdout)
}

func validateConfigFile(path string, out io.Writer) int {
	var devices internal.Devices
	if err := internal.LoadRegisters(path, &devices); err != nil {
		_, _ = fmt.Fprintf(out, "ERROR: cannot load registers file %s: %v\n", path, err)
		return 1
	}

	warnUnknownKeys(path, out)

	total := 0
	for _, item := range devices.Devices {
		for _, slave := range item.Device.Slaves {
			total += len(slave.Registers)
		}
	}

	problems := 0
	if _, err := devices.Resolution(); err != nil {
		_, _ = fmt.Fprintf(out, "INVALID %v\n", err)
		problems++
	}
	problems += validateStorage(path, devices.Source, out)

	for _, item := range devices.Devices {
		for _, problem := range internal.ValidateDevice(item.Device) {
			_, _ = fmt.Fprintf(out, "INVALID device=%q %s\n", item.Device.Name, problem)
			problems++
		}
	}

	_, issues := internal.ValidateDevices(devices)
	for _, issue := range issues {
		_, _ = fmt.Fprintf(out, "INVALID %s\n", issue)
	}
	if len(issues) > 0 {
		_, _ = fmt.Fprintf(out, "%s: %d of %d registers are invalid\n", path, len(issues), total)
	}
	if len(issues) > 0 || problems > 0 {
		return 1
	}
	_, _ = fmt.Fprintf(out, "%s: %d registers OK\n", path, total)
	return 0
}

// validateStorage reports storage outputs the agent would refuse to start
// with, and returns how many problems it found. Legacy type names are only
// warned about.
func validateStorage(path, source string, out io.Writer) int {
	cfg, err := storage.LoadConfig(path)
	if err != nil {
		_, _ = fmt.Fprintf(out, "INVALID storage: %v\n", err)
		return 1
	}

	problems := 0
	enabled := 0
	for _, output := range cfg.Outputs {
		if !output.IsEnabled() {
			continue
		}
		enabled++
		kind, pgCfg, deprecated, err := output.Resolve()
		if err != nil {
			_, _ = fmt.Fprintf(out, "INVALID storage: %v\n", err)
			problems++
			continue
		}
		if deprecated != "" {
			_, _ = fmt.Fprintf(out, "WARNING: %s\n", deprecated)
		}
		switch kind {
		case storage.KindPostgresReadings:
			err = postgres_readings.Config{
				HostEnv:     pgCfg.HostEnv,
				PortEnv:     pgCfg.PortEnv,
				UserEnv:     pgCfg.UserEnv,
				PasswordEnv: pgCfg.PasswordEnv,
				DatabaseEnv: pgCfg.DatabaseEnv,
			}.Validate(output.Name)
			if err == nil && !internal.ValidSource(source) {
				err = fmt.Errorf("storage output %q (%s) needs a top-level source (lowercase letters, digits and _), got %q",
					output.Name, kind, source)
			}
		case storage.KindPostgres:
			err = postgres.Config(pgCfg).Validate(output.Name)
		case storage.KindPostgresShadow:
			err = postgres_shadow.Config(pgCfg).Validate(output.Name)
		}
		if err != nil {
			_, _ = fmt.Fprintf(out, "INVALID storage: %v\n", err)
			problems++
		}
	}
	if enabled == 0 {
		_, _ = fmt.Fprintln(out, "INVALID storage: no enabled storage outputs")
		problems++
	}
	return problems
}

// warnUnknownKeys warns about the keys of the file at path that the agent does
// not know. They do not change the exit status: the agent runs without them.
func warnUnknownKeys(path string, out io.Writer) {
	unknown, err := internal.UnknownKeys(path, internal.Devices{}, storage.FileConfig{})
	if err != nil {
		_, _ = fmt.Fprintf(out, "WARNING: cannot check the names of the keys: %v\n", err)
		return
	}
	for _, message := range unknown {
		_, _ = fmt.Fprintf(out, "WARNING: %s %s\n", path, message)
	}
}
