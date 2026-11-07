package cli

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/pelletier/go-toml/v2"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

const defaultConfigDir = "~/.config/piko"

var configFileNames = []string{
	"config.yaml",
	"config.yml",
	"config.toml",
	"config.json",
}

type fileConfig struct {
	Download downloadConfig `json:"download" yaml:"download" toml:"download"`
	HTTP     httpConfig     `json:"http" yaml:"http" toml:"http"`
	Network  networkConfig  `json:"network" yaml:"network" toml:"network"`
}

type downloadConfig struct {
	Output              *string        `json:"output" yaml:"output" toml:"output"`
	Force               *bool          `json:"force" yaml:"force" toml:"force"`
	Resume              *bool          `json:"resume" yaml:"resume" toml:"resume"`
	ConcurrencyStrategy *string        `json:"concurrency-strategy" yaml:"concurrency-strategy" toml:"concurrency-strategy"`
	Connections         *int           `json:"connections" yaml:"connections" toml:"connections"`
	Retry               *int           `json:"retry" yaml:"retry" toml:"retry"`
	PartSize            *string        `json:"part-size" yaml:"part-size" toml:"part-size"`
	Timeout             configDuration `json:"timeout" yaml:"timeout" toml:"timeout"`
	StallTimeout        configDuration `json:"stall-timeout" yaml:"stall-timeout" toml:"stall-timeout"`
}

type httpConfig struct {
	Protocol  *string          `json:"protocol" yaml:"protocol" toml:"protocol"`
	UserAgent *string          `json:"user-agent" yaml:"user-agent" toml:"user-agent"`
	Insecure  *bool            `json:"insecure" yaml:"insecure" toml:"insecure"`
	Headers   stringListConfig `json:"headers" yaml:"headers" toml:"headers"`
}

type networkConfig struct {
	Proxy           *string          `json:"proxy" yaml:"proxy" toml:"proxy"`
	DNS             stringListConfig `json:"dns" yaml:"dns" toml:"dns"`
	ConnectStrategy *string          `json:"connect-strategy" yaml:"connect-strategy" toml:"connect-strategy"`
	IPFamily        *string          `json:"ip-family" yaml:"ip-family" toml:"ip-family"`
}

func applyConfig(cmd *cobra.Command, opts *cliOptions) error {
	required := cmd.Flags().Changed("config")
	config, err := readConfig(opts.config, required)
	if err == nil && config == nil && !required {
		config, err = readConfig("~/.piko", false)
	}
	if err != nil {
		return err
	}
	if config == nil {
		return nil
	}

	applyValue(cmd, "output", &opts.output, config.Download.Output)
	applyValue(cmd, "force", &opts.force, config.Download.Force)
	applyValue(cmd, "resume", &opts.resume, config.Download.Resume)
	if config.Download.ConcurrencyStrategy != nil {
		opts.concurrencyStrategy = *config.Download.ConcurrencyStrategy
	}
	applyValue(cmd, "connections", &opts.connections, config.Download.Connections)
	applyValue(cmd, "retry", &opts.retries, config.Download.Retry)
	applyValue(cmd, "part-size", &opts.partSize, config.Download.PartSize)
	if config.Download.Timeout.Set && !cmd.Flags().Changed("timeout") {
		opts.timeout = config.Download.Timeout.Duration
	}
	if config.Download.StallTimeout.Set && !cmd.Flags().Changed("stall-timeout") {
		opts.stallTimeout = config.Download.StallTimeout.Duration
	}
	applyValue(cmd, "http", &opts.protocol, config.HTTP.Protocol)
	if config.HTTP.Insecure != nil && !cmd.Flags().Changed("insecure") {
		opts.insecure = *config.HTTP.Insecure
	}
	applyValue(cmd, "connect-strategy", &opts.strategy, config.Network.ConnectStrategy)
	applyValue(cmd, "ip-family", &opts.ipFamily, config.Network.IPFamily)
	if config.HTTP.Headers.Set && !cmd.Flags().Changed("header") {
		opts.headers = config.HTTP.Headers.Values
	}
	applyValue(cmd, "proxy", &opts.proxy, config.Network.Proxy)
	if config.Network.DNS.Set && !cmd.Flags().Changed("dns") {
		opts.dnsServers = compactStrings(config.Network.DNS.Values)
	}
	applyValue(cmd, "user-agent", &opts.userAgent, config.HTTP.UserAgent)
	return nil
}

func readConfig(path string, required bool) (*fileConfig, error) {
	configPath, ok, err := resolveConfigFile(path, required)
	if err != nil || !ok {
		return nil, err
	}

	data, err := os.ReadFile(configPath)
	if err != nil {
		if os.IsNotExist(err) && !required {
			return nil, nil
		}
		return nil, err
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil, nil
	}

	var config fileConfig
	switch strings.ToLower(filepath.Ext(configPath)) {
	case ".json":
		err = json.Unmarshal(data, &config)
	case ".yaml", ".yml":
		err = yaml.Unmarshal(data, &config)
	case ".toml":
		var values map[string]any
		if err = toml.Unmarshal(data, &values); err == nil {
			if data, err = json.Marshal(values); err == nil {
				err = json.Unmarshal(data, &config)
			}
		}
	default:
		err = fmt.Errorf("unsupported config format %q", filepath.Ext(configPath))
	}
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", configPath, err)
	}
	return &config, nil
}

func resolveConfigFile(path string, required bool) (string, bool, error) {
	if path == "" {
		return "", false, nil
	}

	path = expandHome(path)
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) && !required {
			return "", false, nil
		}
		return "", false, err
	}
	if !info.IsDir() {
		return path, true, nil
	}

	for _, name := range configFileNames {
		candidate := filepath.Join(path, name)
		info, err := os.Stat(candidate)
		if err == nil && !info.IsDir() {
			return candidate, true, nil
		}
		if err != nil && !os.IsNotExist(err) {
			return "", false, err
		}
	}
	if required {
		return "", false, fmt.Errorf("no config file found in %s", path)
	}
	return "", false, nil
}

func expandHome(path string) string {
	if path == "~" || strings.HasPrefix(path, "~/") || strings.HasPrefix(path, "~\\") {
		home, err := os.UserHomeDir()
		if err == nil {
			return filepath.Join(home, strings.TrimLeft(path[1:], `/\`))
		}
	}
	return path
}

func applyValue[T any](cmd *cobra.Command, flag string, target *T, value *T) {
	if value != nil && !cmd.Flags().Changed(flag) {
		*target = *value
	}
}
