package valkey

import (
	"strings"

	"github.com/go-hypercube/go-hypercube/config"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// OptionsFromConfig reads explicit shared BROADCAST_* limits and Valkey endpoint/
// credentials settings, without environment lookups, dialing or TLS inference.
func OptionsFromConfig(c config.Config) (Options, error) {
	shared, err := broadcast.FanoutOptionsFromConfig(c)
	o := Options{Fanout: shared}
	if err != nil {
		return o, err
	}
	raw, ok := c.Lookup("BROADCAST_VALKEY_ADDRS")
	if !ok {
		return o, safe("configuration", broadcast.ErrInvalidOptions, config.ErrMissingKey)
	}
	for _, entry := range strings.Split(raw, ",") {
		addr := strings.TrimSpace(entry)
		if addr == "" {
			return o, safe("configuration", broadcast.ErrInvalidOptions, config.ErrInvalidValue)
		}
		o.ClientOptions.InitAddress = append(o.ClientOptions.InitAddress, addr)
	}
	for _, item := range []struct {
		key    string
		target *string
	}{{"BROADCAST_VALKEY_USERNAME", &o.ClientOptions.Username}, {"BROADCAST_VALKEY_PASSWORD", &o.ClientOptions.Password}} {
		if value, ok := c.Lookup(item.key); ok {
			if value == "" {
				return o, safe("configuration", broadcast.ErrInvalidOptions, config.ErrInvalidValue)
			}
			*item.target = value
		}
	}
	return o, nil
}
