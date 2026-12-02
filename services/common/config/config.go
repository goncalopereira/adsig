// Package config reads the settings every service needs from the environment.
package config

import (
	"fmt"
	"os"
	"strings"
)

// Require returns the named environment variables. It returns an error that
// names every one that is unset, so a missing setting is reported in one go.
func Require(names ...string) (map[string]string, error) {
	env := make(map[string]string, len(names))
	var missing []string
	for _, name := range names {
		v := os.Getenv(name)
		if v == "" {
			missing = append(missing, name)
			continue
		}
		env[name] = v
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("environment variables required: %s", strings.Join(missing, ", "))
	}
	return env, nil
}
