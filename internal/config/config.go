// Package config loads pgcurrent's configuration file: the channels clients
// subscribe to and, optionally, how clients are authenticated.
package config

import (
	"errors"
	"fmt"
	"io"
	"os"

	"go.yaml.in/yaml/v3"

	"github.com/gnana997/pgcurrent/internal/auth"
	"github.com/gnana997/pgcurrent/internal/channel"
)

// Config is a loaded configuration file.
type Config struct {
	// Auth says how clients are authenticated; nil if they are not.
	Auth     *auth.Config
	Channels *channel.Set
}

// Load reads the configuration file at path, of the form:
//
//	auth:                     # optional
//	  jwt:
//	    jwks_url: https://auth.example.com/.well-known/jwks.json
//	  cookie: pgcurrent_token
//	channels:
//	  my_orders:
//	    table: public.orders
//	    columns: [id, status, amount]
//	    filter:
//	      user_id: { claim: sub }
//
// See auth.Config and channel.New for the sections. Unknown keys are
// rejected, so a misspelled setting is reported rather than ignored. A
// channel with a filter needs auth: its values come from clients' claims.
func Load(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	defer func() { _ = f.Close() }()
	cfg, err := parse(f)
	if err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	return cfg, nil
}

func parse(r io.Reader) (*Config, error) {
	dec := yaml.NewDecoder(r)
	dec.KnownFields(true)
	var file struct {
		Auth     *auth.Config                  `yaml:"auth"`
		Channels map[string]channel.Definition `yaml:"channels"`
	}
	if err := dec.Decode(&file); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	channels, err := channel.New(file.Channels)
	if err != nil {
		return nil, err
	}
	if file.Auth == nil {
		for _, c := range channels.Channels() {
			if len(c.Filters) > 0 {
				return nil, fmt.Errorf("channel %q has a filter, whose values come from clients' claims; configure auth", c.Name)
			}
		}
	}
	return &Config{Auth: file.Auth, Channels: channels}, nil
}
