package dmctl

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestSkillSyncCreationExamplesAgainstAPI(testContext *testing.T) {
	directory := os.Getenv("DMCTL_SKILL_DIR")
	if directory == "" {
		testContext.Skip("set DMCTL_SKILL_DIR to validate the separately checked-out Skill")
	}
	document, err := skillCommandsDocument(directory)
	if err != nil {
		testContext.Fatal(err)
	}
	data, err := os.ReadFile(document)
	if err != nil {
		testContext.Fatal(err)
	}
	pattern := regexp.MustCompile("(?m)dmctl tasks? create [^`\r\n]+")
	covered := map[string]bool{}
	for _, example := range pattern.FindAllString(string(data), -1) {
		if strings.Contains(example, " --help") {
			continue
		}
		testContext.Run(example, func(testContext *testing.T) {
			root := (&application{out: io.Discard}).root()
			command, remaining, err := root.Find(strings.Fields(example)[1:])
			if err != nil {
				testContext.Fatal(err)
			}
			if err := command.ParseFlags(remaining); err != nil {
				testContext.Fatal(err)
			}
			flags := command.Flags()
			kind, _ := flags.GetString("type")
			if kind != "sync" || flags.Changed("file") || flags.Changed("interactive") {
				return
			}
			policy, _ := flags.GetString("conflict-policy")
			if !flags.Changed("conflict-policy") || !slices.Contains([]string{"overwrite", "newest", "skip", "checksum"}, policy) {
				testContext.Fatal("sync examples must explicitly choose a valid conflict policy")
			}
			for _, manifestFlag := range []string{"manifest-file", "manifest-source"} {
				if flags.Changed(manifestFlag) {
					listType, _ := flags.GetString("list-type")
					if listType != "file" && listType != "dir" {
						testContext.Fatal("manifest examples must explicitly choose a list type")
					}
					covered[manifestFlag] = true
					return
				}
			}
			filterType, _ := flags.GetString("filter-type")
			if !flags.Changed("filter-type") || !slices.Contains([]string{"all", "file_list", "dir_list"}, filterType) {
				testContext.Fatal("sync examples must explicitly choose a valid scope")
			}
			paths, _ := flags.GetStringArray("path")
			if filterType != "all" && (len(paths) == 0 || len(paths) > 1000) {
				testContext.Fatal("inline examples must contain 1 to 1000 explicit paths")
			}
			source, _ := flags.GetString("source")
			destination, _ := flags.GetString("destination")
			client, memory, statuses := manifestAPIClient(testContext)
			var output bytes.Buffer
			app := application{store: remoteTestStore(testContext), http: client, out: &output}
			root = app.root()
			root.SetArgs(append(strings.Fields(example)[1:], "--token=fixture-token"))
			if err := root.ExecuteContext(context.Background()); err != nil {
				testContext.Fatalf("documented sync failed against API: %v; statuses=%v output=%s", err, *statuses, output.String())
			}
			var result struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(output.Bytes(), &result); err != nil {
				testContext.Fatal(err)
			}
			persisted, found := memory.GetTask(result.ID)
			if !found || len(*statuses) != 1 || (*statuses)[0] != http.StatusCreated {
				testContext.Fatalf("incorrect sync persistence: statuses=%v task=%+v", *statuses, persisted)
			}
			if persisted.SourceFS != source || persisted.DestinationFS != destination || string(persisted.ConflictPolicy) != policy || string(persisted.FilterType) != filterType || !slices.Equal(persisted.FilterPaths, paths) {
				testContext.Fatalf("API changed the documented selection: %+v", persisted)
			}
			if persisted.ManifestMode || persisted.DryRun || persisted.IsPublic || persisted.Schedule != "" {
				testContext.Fatalf("unexpected sync mode: %+v", persisted)
			}
			covered[filterType] = true
		})
	}
	for _, mode := range []string{"all", "file_list", "dir_list", "manifest-file", "manifest-source"} {
		if !covered[mode] {
			testContext.Errorf("missing safe sync example for %s", mode)
		}
	}
}

func TestTaskCreateInlinePathLimit(testContext *testing.T) {
	for _, filterType := range []string{"file_list", "dir_list"} {
		for _, count := range []int{1000, 1001} {
			testContext.Run(fmt.Sprintf("%s/%d", filterType, count), func(testContext *testing.T) {
				client, memory, statuses := manifestAPIClient(testContext)
				var output bytes.Buffer
				app := application{store: remoteTestStore(testContext), http: client, out: &output}
				args := []string{"task", "create", "--name", "bounded", "--source", "SOURCE:data/", "--destination", "DEST:backup/", "--filter-type", filterType, "--conflict-policy", "skip", "--yes", "--token=fixture-token", "-o=json"}
				for index := 0; index < count; index++ {
					args = append(args, "--path", fmt.Sprintf("entry-%04d", index))
				}
				root := app.root()
				root.SetArgs(args)
				err := root.ExecuteContext(context.Background())
				if count > 1000 {
					if err == nil || code(err) != 2 || err.Error() != "too_many_values_filter_paths" || len(*statuses) != 0 || output.Len() != 0 {
						testContext.Fatalf("oversized selection reached API: err=%v statuses=%v output=%s", err, *statuses, output.String())
					}
					return
				}
				if err != nil || len(*statuses) != 1 || (*statuses)[0] != http.StatusCreated {
					testContext.Fatalf("bounded selection rejected: err=%v statuses=%v", err, *statuses)
				}
				var result struct {
					ID string `json:"id"`
				}
				if err := json.Unmarshal(output.Bytes(), &result); err != nil {
					testContext.Fatal(err)
				}
				persisted, found := memory.GetTask(result.ID)
				if !found || len(persisted.FilterPaths) != count || string(persisted.FilterType) != filterType || persisted.SourceFS != "SOURCE:data/" {
					testContext.Fatalf("API changed bounded selection: %+v", persisted)
				}
			})
		}
	}
}
