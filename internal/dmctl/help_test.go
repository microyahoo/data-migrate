package dmctl

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"unicode"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

func TestEveryFlagHasMeaningfulHelp(testContext *testing.T) {
	app := application{}
	root := app.root()
	var visit func(*cobra.Command)
	visit = func(command *cobra.Command) {
		check := func(flag *pflag.Flag) {
			if strings.Contains(flag.Usage, "API field:") || strings.Contains(flag.Usage, "Server-side") || !strings.ContainsFunc(flag.Usage, func(character rune) bool { return unicode.Is(unicode.Han, character) }) {
				testContext.Errorf("%s --%s has unhelpful usage: %q", command.CommandPath(), flag.Name, flag.Usage)
			}
		}
		command.LocalNonPersistentFlags().VisitAll(check)
		command.PersistentFlags().VisitAll(check)
		for _, child := range command.Commands() {
			visit(child)
		}
	}
	visit(root)
}

func TestFlagHelpUsesCommandContext(testContext *testing.T) {
	for _, scenario := range []struct {
		command, flag, want string
	}{
		{"env switch", "name", "目标环境名称"},
		{"tasks list", "priority", "精确筛选"},
		{"tasks list", "owner", "--owner xxxx"},
		{"tasks list", "time-field", "最后更新时间"},
		{"tasks list", "time-from", "UTC 日期"},
		{"tasks create", "priority", "整数越大越优先"},
		{"tasks create", "files-per-shard", "500000"},
		{"tasks create", "schedule", "创建时"},
		{"tasks shard list", "path", "包含文本"},
		{"task shard list", "worker", "只查看"},
		{"task shard list", "status", "succeeded"},
		{"task shard logs", "export", "不覆盖已有文件"},
		{"task shard logs", "export-timeout", "5m"},
		{"task shard logs", "limit", "--export"},
		{"tasks create", "file", "JSON/YAML"},
		{"tasks create", "manifest-file", "每行一个路径"},
		{"tasks create", "manifest-source", "远端清单"},
		{"remotes create", "type", "rclone 存储后端"},
		{"remotes update", "name", "远端名称"},
		{"regions update", "name", "显示名称"},
		{"pool create", "code", "default 保留"},
		{"pool update", "name", "显示名称"},
		{"pool members", "member", "不是追加"},
		{"pool workers", "worker-id", "完整工作节点 ID 列表"},
		{"worker update", "pool", "--pool default"},
		{"worker update", "file", "只接受 max_shards、region、pool"},
	} {
		testContext.Run(scenario.command+"/"+scenario.flag, func(testContext *testing.T) {
			app := application{}
			command, _, err := app.root().Find(strings.Fields(scenario.command))
			if err != nil || command.Flags().Lookup(scenario.flag) == nil || !strings.Contains(command.Flags().Lookup(scenario.flag).Usage, scenario.want) {
				testContext.Fatalf("missing contextual help: %v", err)
			}
		})
	}
}

func TestTaskHelpIsOffline(testContext *testing.T) {
	var output bytes.Buffer
	app := application{out: &output}
	command := app.root()
	command.SetOut(&output)
	command.SetArgs([]string{"task", "create", "--help"})
	if err := command.ExecuteContext(context.Background()); err != nil {
		testContext.Fatal(err)
	}
	for _, want := range []string{"dmctl 不提供修改已有任务配置或复制任务的命令", "--priority 10", "--manifest-file", "不抢占", "示例："} {
		if !strings.Contains(output.String(), want) {
			testContext.Fatalf("missing %q: %s", want, output.String())
		}
	}
}

func TestEveryCommandHasChineseHelp(testContext *testing.T) {
	app := application{}
	var visit func(*cobra.Command)
	visit = func(command *cobra.Command) {
		if command.Hidden {
			return
		}
		testContext.Run(command.CommandPath(), func(testContext *testing.T) {
			for field, text := range map[string]string{"Short": command.Short, "Long": command.Long} {
				if field == "Long" && text == "" {
					continue
				}
				if !strings.ContainsFunc(text, func(character rune) bool { return unicode.Is(unicode.Han, character) }) {
					testContext.Errorf("%s is not Chinese: %q", field, text)
				}
			}
			var output bytes.Buffer
			helpApp := application{out: &output}
			root := helpApp.root()
			args := strings.Fields(command.CommandPath())[1:]
			root.SetArgs(append(args, "--help"))
			if err := root.ExecuteContext(context.Background()); err != nil {
				testContext.Fatal(err)
			}
			description := command.Short
			if command.Long != "" {
				description = command.Long
			}
			if !strings.Contains(output.String(), description) {
				testContext.Fatalf("description missing: %s", output.String())
			}
			if !strings.Contains(output.String(), "用法：") {
				testContext.Fatalf("Chinese usage missing: %s", output.String())
			}
			for _, english := range []string{"Usage:", "Available Commands:", "Flags:", "Help about", "Generate the autocompletion", "Read one", "Manage DataFlux"} {
				if strings.Contains(output.String(), english) {
					testContext.Errorf("English help %q remains: %s", english, output.String())
				}
			}
		})
		for _, child := range command.Commands() {
			visit(child)
		}
	}
	visit(app.root())
}

func TestResourceCommandHierarchy(testContext *testing.T) {
	app := application{}
	root := app.root()
	for _, command := range root.Commands() {
		for _, name := range append([]string{command.Name()}, command.Aliases...) {
			if name == "shard" || name == "shards" || name == "fs" || name == "user" || name == "users" {
				testContext.Errorf("resource child remains at root: %s", name)
			}
		}
	}
	for _, scenario := range []struct{ input, path string }{
		{"task shard list", "dmctl tasks shard list"},
		{"tasks shards list", "dmctl tasks shard list"},
		{"task shard progress", "dmctl tasks shard progress"},
		{"task shard progress-batch", "dmctl tasks shard progress-batch"},
		{"task shard logs", "dmctl tasks shard logs"},
		{"task shard retry", "dmctl tasks shard retry"},
		{"remote fs stat", "dmctl remotes fs stat"},
		{"remotes fs list-dirs", "dmctl remotes fs list-dirs"},
		{"remote fs list-files", "dmctl remotes fs list-files"},
	} {
		command, remaining, err := root.Find(strings.Fields(scenario.input))
		if err != nil || len(remaining) != 0 || command.CommandPath() != scenario.path {
			testContext.Errorf("%s: command=%v remaining=%v error=%v", scenario.input, command, remaining, err)
		}
	}
}

func TestNestedCommandTokenInheritance(testContext *testing.T) {
	for _, input := range []string{
		"task --token explicit shard progress --shard-id shard_123",
		"task shard --token explicit progress --shard-id shard_123",
		"task shard progress --shard-id shard_123 --token explicit",
		"remote --token explicit fs stat --fs archive: --region aliyun",
		"remote fs --token explicit stat --fs archive: --region aliyun",
		"remote fs stat --fs archive: --region aliyun --token explicit",
	} {
		testContext.Run(input, func(testContext *testing.T) {
			app := application{}
			command, remaining, err := app.root().Find(strings.Fields(input))
			if err != nil {
				testContext.Fatal(err)
			}
			if err := command.ParseFlags(remaining); err != nil {
				testContext.Fatal(err)
			}
			if app.token != "explicit" || len(command.Flags().Args()) != 0 {
				testContext.Fatalf("token or arguments lost: token=%q args=%v", app.token, command.Flags().Args())
			}
			if err := command.ValidateArgs(command.Flags().Args()); err != nil {
				testContext.Fatal(err)
			}
		})
	}
}

func TestNestedCommandCompletionOffline(testContext *testing.T) {
	for _, scenario := range []struct{ input, want string }{
		{"task", "shard"},
		{"task shard", "progress"},
		{"remote", "fs"},
		{"remote fs", "list-files"},
	} {
		testContext.Run(scenario.input, func(testContext *testing.T) {
			var output bytes.Buffer
			app := application{out: &output}
			root := app.root()
			root.SetErr(&output)
			args := append([]string{"__complete"}, strings.Fields(scenario.input)...)
			root.SetArgs(append(args, ""))
			if err := root.ExecuteContext(context.Background()); err != nil {
				testContext.Fatal(err)
			}
			if !strings.Contains(output.String(), scenario.want+"\t") {
				testContext.Fatalf("missing completion %s: %s", scenario.want, output.String())
			}
		})
	}
}

func TestTaskHelpHasNoCopyCommand(testContext *testing.T) {
	for _, args := range [][]string{{"task"}, {"task", "create"}, {"task", "detail"}} {
		testContext.Run(strings.Join(args, "/"), func(testContext *testing.T) {
			var output bytes.Buffer
			app := application{out: &output}
			command := app.root()
			command.SetOut(&output)
			command.SetArgs(append(args, "--help"))
			if err := command.ExecuteContext(context.Background()); err != nil {
				testContext.Fatal(err)
			}
			for _, line := range strings.Split(output.String(), "\n") {
				words := strings.Fields(line)
				if len(words) > 0 && words[0] == "copy" || strings.Contains(line, "task copy") {
					testContext.Fatalf("obsolete copy command in help: %s", output.String())
				}
			}
		})
	}
}

func TestTaskCreateFlagsDoNotDescribeCopy(testContext *testing.T) {
	app := application{}
	command, _, err := app.root().Find([]string{"task", "create"})
	if err != nil {
		testContext.Fatal(err)
	}
	for _, name := range []string{"name", "path"} {
		flag := command.Flags().Lookup(name)
		if flag == nil || strings.Contains(flag.Usage, "复制") {
			testContext.Errorf("--%s still describes the removed copy command: %v", name, flag)
		}
	}
}

func TestShareHelpRequiresLogin(testContext *testing.T) {
	for _, name := range []string{"share", "share-link", "detail"} {
		testContext.Run(name, func(testContext *testing.T) {
			var output bytes.Buffer
			app := application{out: &output}
			command := app.root()
			command.SetOut(&output)
			command.SetArgs([]string{"task", name, "--help"})
			if err := command.ExecuteContext(context.Background()); err != nil {
				testContext.Fatal(err)
			}
			if !strings.Contains(output.String(), "登录后") || strings.Contains(output.String(), "无需登录") {
				testContext.Fatalf("incorrect share access promise: %s", output.String())
			}
		})
	}
}
