package dmctl

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

const maxConfig = 1 << 20

var unchanged = errors.New("configuration unchanged")

const localServerEnv = "DMCTL_LOCAL_SERVER"

const defaultLocalServer = "http://127.0.0.1:8080"

const defaultEnvironment = "local"

type environmentDefinition struct {
	name   string
	server string // empty for local: resolved on use
	local  bool
}

// environmentDefinitions is the single source of truth for the environment
// list, server URLs, completion and the hosts the local profile must not use.
var environmentDefinitions = []environmentDefinition{
	{name: "prod", server: "https://dataflux.example.com"},
	{name: "local", local: true},
}

func isLocalEnvironment(name string) bool {
	for _, environment := range environmentDefinitions {
		if environment.name == name {
			return environment.local
		}
	}
	return false
}

func environmentNames() []string {
	names := make([]string, 0, len(environmentDefinitions))
	for _, environment := range environmentDefinitions {
		names = append(names, environment.name)
	}
	return names
}

func environmentServer(name string) string {
	for _, environment := range environmentDefinitions {
		if environment.name != name {
			continue
		}
		if !environment.local {
			return environment.server
		}
		override := strings.TrimSpace(os.Getenv(localServerEnv))
		if override == "" {
			return defaultLocalServer
		}
		parsed, err := parseLocalServer(override)
		if err != nil {
			return strings.TrimRight(override, "/")
		}
		return strings.ToLower(parsed.Scheme) + "://" + parsed.Host
	}
	return ""
}

var reservedHosts = func() map[string]bool {
	hosts := make(map[string]bool)
	for _, environment := range environmentDefinitions {
		if environment.local || environment.server == "" {
			continue
		}
		parsed, err := url.Parse(environment.server)
		if err != nil || parsed.Hostname() == "" {
			panic("dmctl: invalid fixed environment server " + environment.name)
		}
		hosts[normalizedHost(parsed.Hostname())] = true
	}
	return hosts
}()

func normalizedHost(host string) string {
	return strings.TrimSuffix(strings.ToLower(host), ".")
}

func reservedEnvironmentHosts() map[string]bool { return reservedHosts }

// validateLocalServer keeps DMCTL_LOCAL_SERVER from silently pointing at a
// shared remote deployment; the local profile sends requests anonymously.
func parseLocalServer(server string) (*url.URL, error) {
	parsed, err := url.Parse(strings.TrimSpace(server))
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" {
		return nil, failure(2, "invalid_local_server")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.Opaque != "" || (parsed.Path != "" && parsed.Path != "/") {
		return nil, failure(2, "invalid_local_server")
	}
	if reservedHosts[normalizedHost(parsed.Hostname())] {
		return nil, failure(2, "invalid_local_server")
	}
	return parsed, nil
}

func validateLocalServer(server string) error {
	_, err := parseLocalServer(server)
	return err
}

type session struct {
	Environment string    `yaml:"environment"`
	Token       string    `yaml:"access_token"`
	Expires     time.Time `yaml:"expires_at"`
	Username    string    `yaml:"username"`
	Owner       string    `yaml:"ownership_id"`
}
type config struct {
	Schema      int      `yaml:"schema_version"`
	Revision    uint64   `yaml:"revision"`
	Environment string   `yaml:"environment"`
	Session     *session `yaml:"active_session,omitempty"`
}

func (cfg config) valid() bool {
	if cfg.Schema != 2 || environmentServer(cfg.Environment) == "" {
		return false
	}
	s := cfg.Session
	return s == nil || (s.Environment == cfg.Environment && s.Token != "" && s.Username != "" && s.Owner != "" && !s.Expires.IsZero())
}

func sameConfig(left, right config) bool {
	return left.Schema == right.Schema && left.Revision == right.Revision && left.Environment == right.Environment && sameSession(left.Session, right.Session)
}

func decodeConfig(data []byte) (config, error) {
	var cfg config
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if dec.Decode(&cfg) != nil || dec.Decode(new(any)) != io.EOF || !cfg.valid() {
		return config{}, failure(6, "invalid_config")
	}
	return cfg, nil
}

type configStore struct{ dir string }

func (store configStore) access(ctx context.Context, change func(*config) error) (config, error) {
	var cfg config
	dir := store.dir
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return cfg, err
		}
		dir = filepath.Join(home, ".dmctl")
	}
	if change == nil {
		if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
			return config{Schema: 2, Environment: defaultEnvironment}, nil
		}
	}
	if err := makePrivateDir(dir); err != nil && !errors.Is(err, os.ErrExist) {
		return cfg, err
	}
	if err := privatePath(dir, true); err != nil {
		return cfg, err
	}
	lockpath := filepath.Join(dir, "config.lock")
	if err := privatePath(lockpath, false); err != nil && !errors.Is(err, os.ErrNotExist) {
		return cfg, err
	}
	lock, err := os.OpenFile(lockpath, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return cfg, err
	}
	defer lock.Close()
	if err = privatePath(lockpath, false); err != nil {
		return cfg, err
	}
	if err = lockFile(ctx, lock); err != nil {
		return cfg, err
	}
	tmp := filepath.Join(dir, "config.yaml.tmp")
	if err = privatePath(tmp, false); err == nil {
		if err = os.Remove(tmp); err != nil {
			return cfg, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return cfg, err
	}
	file := filepath.Join(dir, "config.yaml")
	cfg = config{Schema: 2, Environment: defaultEnvironment}
	if err = privatePath(file, false); err == nil {
		in, err := os.Open(file)
		if err != nil {
			return cfg, err
		}
		data, err := io.ReadAll(io.LimitReader(in, maxConfig+1))
		in.Close()
		if err != nil || len(data) > maxConfig {
			return cfg, failure(6, "invalid_config")
		}
		cfg, err = decodeConfig(data)
		if err != nil {
			return cfg, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return cfg, err
	}
	if change == nil {
		return cfg, nil
	}
	if err = change(&cfg); err != nil {
		if errors.Is(err, unchanged) {
			return cfg, nil
		}
		return cfg, err
	}
	cfg.Revision++
	if !cfg.valid() {
		return cfg, failure(6, "invalid_config")
	}
	data, err := yaml.Marshal(cfg)
	if err != nil || len(data) > maxConfig {
		return cfg, failure(6, "invalid_config")
	}
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return cfg, err
	}
	defer os.Remove(tmp)
	_, err = out.Write(data)
	if err == nil {
		err = out.Sync()
	}
	closeErr := out.Close()
	if err != nil {
		return cfg, err
	}
	if closeErr != nil {
		return cfg, closeErr
	}
	if err = replaceConfig(tmp, file); err != nil {
		return cfg, err
	}
	if syncConfigDir(dir) != nil {
		return cfg, failure(6, "config_durability_unknown")
	}
	return cfg, nil
}
