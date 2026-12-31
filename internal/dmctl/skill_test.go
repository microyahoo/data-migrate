package dmctl

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"go.yaml.in/yaml/v3"
)

func validateSkillCommand(text string) error {
	arguments := strings.Fields(text)
	if len(arguments) < 2 || arguments[0] != "dmctl" || strings.ContainsAny(text, "|;&<>$\r\n") {
		return fmt.Errorf("invalid documented command")
	}
	app := application{out: io.Discard}
	root := app.root()
	root.InitDefaultCompletionCmd()
	command, remaining, err := root.Find(arguments[1:])
	if err != nil || command == root || command.HasSubCommands() {
		return fmt.Errorf("command is not an implemented leaf")
	}
	if err := command.ParseFlags(remaining); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if help, _ := command.Flags().GetBool("help"); help {
		return nil
	}
	if err := command.ValidateArgs(command.Flags().Args()); err != nil {
		return err
	}
	return root.PersistentPreRunE(command, command.Flags().Args())
}

func skillCommandsDocument(directory string) (string, error) {
	for _, name := range []string{"cli/tasks.md", "references/commands.md"} {
		path := filepath.Join(directory, name)
		if _, err := os.Stat(path); err == nil {
			return path, nil
		} else if !os.IsNotExist(err) {
			return "", err
		}
	}
	return "", fmt.Errorf("Skill command reference not found in cli/tasks.md or references/commands.md")
}

func TestDocumentedCommandValidation(testContext *testing.T) {
	home := testContext.TempDir()
	testContext.Setenv("HOME", home)
	testContext.Setenv("USERPROFILE", home)
	for _, scenario := range []struct {
		command string
		valid   bool
	}{
		{"dmctl version -o json", true},
		{"dmctl version --client-only", true},
		{"dmctl version --meta", true},
		{"dmctl version --json", true},
		{"dmctl healthcheck", true},
		{"dmctl --json env list", true},
		{"dmctl env list --json", true},
		{"dmctl users list", false},
		{"dmctl user list", false},
		{"dmctl env prod", false},
		{"dmctl env --switch prod", false},
		{"dmctl env", false},
		{"dmctl env list", true},
		{"dmctl env switch --name prod", true},
		{"dmctl env switch --name local", true},
		{"dmctl env switch", false},
		{"dmctl env switch --name unknown", false},
		{"dmctl login", true},
		{"dmctl whoami -o json", true},
		{"dmctl task detail --help", true},
		{"dmctl task shard detail --help", true},
		{"dmctl task shard progress --shard-id SHARD_ID -o json", true},
		{"dmctl remote fs stat --fs archive: --region aliyun", true},
		{"dmctl shards progress SHARD_ID", false},
		{"dmctl fs stat archive: --region aliyun", false},
		{"dmctl task shards TASK_ID", false},
		{"dmctl completion bash", true},
		{"dmctl tasks create", true},
		{"dmctl auth whoami", false},
		{"dmctl profile use prod", false},
		{"dmctl env unknown", false},
		{"dmctl login --password secret", false},
		{"dmctl whoami -o xml", false},
		{"dmctl task shard progress", false},
		{"dmctl task shard progress --shard-id id --all", false},
		{"dmctl task shard", false},
		{"dmctl completion unsupported", false},
		{"dmctl whoami | cat", false},
	} {
		testContext.Run(scenario.command, func(testContext *testing.T) {
			err := validateSkillCommand(scenario.command)
			if (err == nil) != scenario.valid {
				testContext.Fatalf("unexpected validation result: %v", err)
			}
		})
	}
}

func TestSkillContract(testContext *testing.T) {
	directory := os.Getenv("DMCTL_SKILL_DIR")
	if directory == "" {
		testContext.Skip("set DMCTL_SKILL_DIR to validate the separately checked-out Skill")
	}
	home := testContext.TempDir()
	testContext.Setenv("HOME", home)
	testContext.Setenv("USERPROFILE", home)
	pattern := regexp.MustCompile("`(dmctl [^`\r\n]+)`")
	linkPattern := regexp.MustCompile(`\[[^\]]+\]\(([^)]+)\)`)
	var documents []string
	err := filepath.WalkDir(directory, func(path string, entry fs.DirEntry, walkError error) error {
		if walkError != nil {
			return walkError
		}
		if entry.IsDir() && entry.Name() == ".git" {
			return filepath.SkipDir
		}
		if !entry.IsDir() && filepath.Ext(path) == ".md" {
			documents = append(documents, path)
		}
		return nil
	})
	if err != nil {
		testContext.Fatal(err)
	}
	for _, name := range []string{"SKILL.md", "README.md"} {
		if _, err := os.Stat(filepath.Join(directory, name)); err != nil {
			testContext.Fatal(err)
		}
	}
	if _, err := skillCommandsDocument(directory); err != nil {
		testContext.Fatal(err)
	}
	manifestData, err := os.ReadFile(filepath.Join(directory, ".skill", "skill-manifest.json"))
	if err != nil {
		testContext.Fatal(err)
	}
	var manifest map[string]any
	if err := json.Unmarshal(manifestData, &manifest); err != nil {
		testContext.Fatal(err)
	}
	for _, field := range []string{"name", "displayName", "description", "author"} {
		value, ok := manifest[field].(string)
		if !ok || strings.TrimSpace(value) == "" {
			testContext.Fatalf("missing Skill manifest field: %s", field)
		}
	}
	if manifest["name"] != "dmctl-skill" {
		testContext.Fatal("Skill manifest and frontmatter names must match")
	}
	for field, required := range map[string][]string{
		"capability_description": {"dataflux_pool_manage"},
		"keywords":               {"资源池", "日志导出"},
	} {
		values, ok := manifest[field].([]any)
		if !ok {
			testContext.Fatalf("Skill manifest %s must be a list", field)
		}
		for _, want := range required {
			found := false
			for _, value := range values {
				if value == want {
					found = true
					break
				}
			}
			if !found {
				testContext.Errorf("Skill manifest %s missing %q", field, want)
			}
		}
	}
	root := (&application{out: io.Discard}).root()
	documented := map[string]bool{}
	logExportDocumented := false
	count := 0
	for _, path := range documents {
		name, err := filepath.Rel(directory, path)
		if err != nil {
			testContext.Fatal(err)
		}
		file, err := os.Open(path)
		if err != nil {
			testContext.Fatal(err)
		}
		data, err := io.ReadAll(io.LimitReader(file, (64<<10)+1))
		file.Close()
		if err != nil || len(data) > 64<<10 {
			testContext.Fatal("Skill document unreadable or too large")
		}
		if name == "SKILL.md" {
			sections := strings.SplitN(string(data), "---", 3)
			if len(sections) != 3 || sections[0] != "" {
				testContext.Fatal("missing Skill frontmatter")
			}
			var metadata struct {
				Name        string `yaml:"name"`
				Description string `yaml:"description"`
			}
			decoder := yaml.NewDecoder(strings.NewReader(sections[1]))
			decoder.KnownFields(true)
			if decoder.Decode(&metadata) != nil || metadata.Name != "dmctl-skill" || strings.TrimSpace(metadata.Description) == "" {
				testContext.Fatal("invalid Skill frontmatter")
			}
			if utf8.RuneCount(data) > 5000 || utf8.RuneCountInString(metadata.Description) > 1024 {
				testContext.Fatal("Skill entry or description exceeds the recommended length")
			}
		}
		if name == "README.md" {
			for _, section := range []string{"简介", "能力速查", "话术速查", "安装", "环境变量"} {
				if !regexp.MustCompile(`(?m)^## .*` + section).Match(data) {
					testContext.Errorf("README missing section: %s", section)
				}
			}
		}
		for _, link := range linkPattern.FindAllSubmatch(data, -1) {
			target := strings.SplitN(string(link[1]), "#", 2)[0]
			if target == "" || strings.Contains(target, "://") {
				continue
			}
			if _, err := os.Stat(filepath.Join(filepath.Dir(path), target)); err != nil {
				testContext.Errorf("%s: broken reference %s: %v", name, target, err)
			}
		}
		commands := pattern.FindAllSubmatch(data, -1)
		if len(commands) == 0 && (name == "SKILL.md" || name == "references/commands.md") {
			testContext.Fatalf("no verifiable commands in %s", name)
		}
		for _, match := range commands {
			if err := validateSkillCommand(string(match[1])); err != nil {
				testContext.Errorf("%s: %s: %v", name, match[1], err)
				continue
			}
			command, _, err := root.Find(strings.Fields(string(match[1]))[1:])
			if err != nil {
				testContext.Fatal(err)
			}
			documented[command.CommandPath()] = true
			if command.CommandPath() == "dmctl tasks shard logs" && strings.Contains(string(match[1]), " --export ") {
				logExportDocumented = true
			}
			count++
		}
	}
	var checkCoverage func(*cobra.Command)
	checkCoverage = func(command *cobra.Command) {
		if command.HasSubCommands() {
			for _, child := range command.Commands() {
				checkCoverage(child)
			}
		} else if !documented[command.CommandPath()] {
			testContext.Errorf("Skill does not document business command: %s", command.CommandPath())
		}
	}
	for _, command := range root.Commands() {
		if command.PersistentFlags().Lookup("token") != nil {
			checkCoverage(command)
		}
	}
	if !logExportDocumented {
		testContext.Error("Skill does not document shard log export")
	}
	if _, err := os.Stat(filepath.Join(home, ".dmctl")); !os.IsNotExist(err) {
		testContext.Fatal("Skill validation accessed user configuration")
	}
	testContext.Logf("validated %d documented commands in %d documents without executing them", count, len(documents))
}
