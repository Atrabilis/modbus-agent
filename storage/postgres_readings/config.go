package postgres_readings

import "fmt"

// Defaults for the target tables, matching sql/readings.sql.
const (
	DefaultSchema    = "bronze"
	DefaultTable     = "readings"
	DefaultMapsTable = "maps"
)

type Config struct {
	HostEnv     string `yaml:"host_env"`
	PortEnv     string `yaml:"port_env"`
	UserEnv     string `yaml:"user_env"`
	PasswordEnv string `yaml:"password_env"`
	DatabaseEnv string `yaml:"database_env"`
	Schema      string `yaml:"schema"`
	Table       string `yaml:"table"`
	MapsTable   string `yaml:"maps_table,omitempty"`
}

// WithDefaults fills the target names left empty.
func (c Config) WithDefaults() Config {
	if c.Schema == "" {
		c.Schema = DefaultSchema
	}
	if c.Table == "" {
		c.Table = DefaultTable
	}
	if c.MapsTable == "" {
		c.MapsTable = DefaultMapsTable
	}
	return c
}

func (c Config) Validate(outputName string) error {
	if outputName == "" {
		return fmt.Errorf("storage output name is empty")
	}
	required := []struct{ key, value string }{
		{"host_env", c.HostEnv},
		{"port_env", c.PortEnv},
		{"user_env", c.UserEnv},
		{"password_env", c.PasswordEnv},
		{"database_env", c.DatabaseEnv},
	}
	for _, r := range required {
		if r.value == "" {
			return fmt.Errorf("storage.outputs[%s].postgres_readings.%s is empty", outputName, r.key)
		}
	}
	return nil
}
