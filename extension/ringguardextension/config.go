package ringguardextension

import (
	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
)

// Config names the two headers the guard reads (spec rule 5: both names
// can be changed).
type Config struct {
	// VersionHeader carries the version of the ring that routed a request.
	VersionHeader string `mapstructure:"version_header"`
	// StartTokenHeader carries a receiver's start token, in a fence call
	// that opens it and in the replies of a closed receiver.
	StartTokenHeader string `mapstructure:"start_token_header"`
}

// Validate refuses header names the guard cannot use.
func (c *Config) Validate() error {
	_, err := receiver.NewGuard(c.VersionHeader, c.StartTokenHeader)
	return err
}
