package valkey

import (
	"errors"
	"testing"

	"github.com/go-hypercube/go-hypercube/config"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

// settings supplies explicit configuration and never reads the process environment.
type settings map[string]string

func (s settings) Lookup(k string) (string, bool)  { v, ok := s[k]; return v, ok }
func (s settings) ReadString(k string) string      { return s[k] }
func (settings) ReadInt(string) (int64, error)     { return 0, config.ErrMissingKey }
func (settings) ReadFloat(string) (float64, error) { return 0, config.ErrMissingKey }
func TestValkeyConfiguration(t *testing.T) {
	o, err := OptionsFromConfig(settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_VALKEY_ADDRS": " one:1, two:2 ", "BROADCAST_VALKEY_USERNAME": "user", "BROADCAST_VALKEY_PASSWORD": "secret"})
	if err != nil || len(o.ClientOptions.InitAddress) != 2 || o.ClientOptions.InitAddress[0] != "one:1" || o.ClientOptions.InitAddress[1] != "two:2" || o.ClientOptions.Username != "user" || o.ClientOptions.Password != "secret" {
		t.Fatal("configuration lost", err)
	}
	for _, c := range []config.Config{nil, settings(nil), settings{"BROADCAST_NAMESPACE": "test"}, settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_VALKEY_ADDRS": ""}, settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_VALKEY_ADDRS": "one:1,,two:2"}, settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_VALKEY_ADDRS": "one:1, "}, settings{"BROADCAST_NAMESPACE": "test", "BROADCAST_VALKEY_ADDRS": "one:1", "BROADCAST_VALKEY_PASSWORD": ""}} {
		if _, err := OptionsFromConfig(c); !errors.Is(err, broadcast.ErrInvalidOptions) {
			t.Fatal(err)
		}
	}
}
