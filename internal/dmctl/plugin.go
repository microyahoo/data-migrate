package dmctl

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/spf13/cobra"
)

const (
	moduleName           = "dataflux"
	moduleBinary         = "dmctl"
	moduleMinCoreVersion = "0.1.0"
)

var moduleVersionPattern = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?(\+[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$`)

func moduleVersion(version string) string {
	version = strings.TrimPrefix(strings.TrimSpace(version), "v")
	if moduleVersionPattern.MatchString(version) {
		withoutBuild, _, _ := strings.Cut(version, "+")
		_, prerelease, _ := strings.Cut(withoutBuild, "-")
		valid := true
		for _, identifier := range strings.Split(prerelease, ".") {
			if len(identifier) > 1 && identifier[0] == '0' && strings.Trim(identifier, "0123456789") == "" {
				valid = false
			}
		}
		if valid {
			return version
		}
	}
	build := strings.Map(func(character rune) rune {
		if character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' || character >= '0' && character <= '9' || character == '-' || character == '.' {
			return character
		}
		return '-'
	}, version)
	identifiers := strings.FieldsFunc(build, func(character rune) bool { return character == '.' })
	if len(identifiers) == 0 {
		return "0.0.0-dev"
	}
	return "0.0.0-dev+" + strings.Join(identifiers, ".")
}

func (app *application) emitJSON(result any) error {
	data, err := json.Marshal(result)
	if err != nil {
		return failure(6, "output_failed")
	}
	return app.writeOutput(append(data, '\n'))
}

func (app *application) moduleMetadata() error {
	return app.emitJSON(record{
		"protocol_version": "1",
		"name":             moduleName,
		"binary":           moduleBinary,
		"version":          moduleVersion(Version),
		"description":      "DataFlux 数据流转与任务管理命令行工具",
		"min_core_version": moduleMinCoreVersion,
	})
}

func (store configStore) checkHealth() error {
	directory := store.dir
	if directory == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		directory = filepath.Join(home, ".dmctl")
	}
	if err := privatePath(directory, true); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	path := filepath.Join(directory, "config.yaml")
	if err := privatePath(path, false); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxConfig+1))
	if err != nil {
		return err
	}
	if len(data) > maxConfig {
		return failure(6, "invalid_config")
	}
	cfg, err := decodeConfig(data)
	if err != nil {
		return err
	}
	if isLocalEnvironment(cfg.Environment) {
		return validateLocalServer(environmentServer(cfg.Environment))
	}
	return nil
}

func (app *application) healthcheckCommand(cmd *cobra.Command, _ []string) error {
	if err := app.store.checkHealth(); err != nil {
		return failure(1, "健康检查失败："+humanError(err.Error()))
	}
	return nil
}
