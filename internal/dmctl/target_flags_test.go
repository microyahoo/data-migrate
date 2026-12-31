package dmctl

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

func TestResourceTargetsRequireNamedFlags(testContext *testing.T) {
	for _, resource := range []struct {
		prefix, flag, commands string
	}{
		{"task", "task-id", "detail watch stop rerun delete share share-link visibility"},
		{"task shard", "task-id", "list"},
		{"task shard", "shard-id", "detail progress logs retry"},
		{"worker", "worker-id", "detail resources update enable disable delete"},
		{"remote", "remote-id", "detail update delete"},
		{"region", "region-id", "update delete"},
		{"pool", "pool-id", "detail update delete members workers"},
		{"remote fs", "fs", "stat list-dirs list-files"},
	} {
		for _, name := range strings.Fields(resource.commands) {
			testContext.Run(resource.prefix+"/"+name, func(testContext *testing.T) {
				for _, scenario := range []struct {
					args  []string
					valid bool
				}{
					{nil, false},
					{[]string{"--" + resource.flag, ""}, false},
					{[]string{"--" + resource.flag, " "}, false},
					{[]string{"known-id"}, false},
					{[]string{"known-id", "--" + resource.flag, "another-id"}, false},
					{[]string{"--" + resource.flag, "known-id"}, true},
				} {
					app := application{}
					command, _, err := app.root().Find(strings.Fields(resource.prefix + " " + name))
					if err != nil {
						testContext.Fatal(err)
					}
					if err := command.ParseFlags(scenario.args); err != nil {
						testContext.Fatal(err)
					}
					err = command.ValidateArgs(command.Flags().Args())
					if (err == nil) != scenario.valid {
						testContext.Errorf("args=%v valid=%v error=%v", scenario.args, scenario.valid, err)
					}
					if command.Flags().Lookup(resource.flag).Annotations[cobra.BashCompOneRequiredFlag][0] != "true" {
						testContext.Error("target flag not marked required for completion")
					}
				}
			})
		}
	}
}

func TestBatchProgressUsesRepeatedShardFlags(testContext *testing.T) {
	for _, count := range []int{0, 1, 100, 101} {
		app := application{}
		command, _, _ := app.root().Find([]string{"task", "shard", "progress-batch"})
		args := []string{}
		for index := 0; index < count; index++ {
			args = append(args, "--shard-id", "shard-1")
		}
		if err := command.ParseFlags(args); err != nil {
			testContext.Fatal(err)
		}
		err := command.ValidateArgs(command.Flags().Args())
		if (err == nil) != (count >= 1 && count <= 100) {
			testContext.Errorf("count=%d error=%v", count, err)
		}
	}
	for _, args := range [][]string{{"shard-1"}, {"--shard-id", ""}, {"--shard-id", "../bad"}, {"--shard-id", "shard-1,shard-2"}} {
		app := application{}
		command, _, _ := app.root().Find([]string{"task", "shard", "progress-batch"})
		if err := command.ParseFlags(args); err != nil {
			testContext.Fatal(err)
		}
		if command.ValidateArgs(command.Flags().Args()) == nil {
			testContext.Errorf("accepted invalid batch: %v", args)
		}
	}
}

func TestRequiredTargetCompletionIsOffline(testContext *testing.T) {
	var output bytes.Buffer
	app := application{out: &output}
	root := app.root()
	root.SetErr(&output)
	root.SetArgs([]string{"__complete", "task", "detail", "--task"})
	if err := root.ExecuteContext(context.Background()); err != nil {
		testContext.Fatal(err)
	}
	if !strings.Contains(output.String(), "--task-id") {
		testContext.Fatalf("missing target flag completion: %s", output.String())
	}
}
