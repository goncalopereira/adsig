// Package config reads the settings every service needs from the environment.
package config

import (
	"log"
	"os"
)

// Required returns the environment variable, or exits if it is not set.
func Required(name string) string {
	v := os.Getenv(name)
	if v == "" {
		log.Fatalf("%s environment variable is required", name)
	}
	return v
}
