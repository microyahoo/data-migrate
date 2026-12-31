package deploy_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

func TestMigrationJobPolicy(t *testing.T) {
	manifest, err := os.ReadFile(filepath.Join("..", "..", "deploy", "k8s", "03-migrate.yaml"))
	require.NoError(t, err)
	var job struct {
		Spec struct {
			ActiveDeadlineSeconds *int64 `yaml:"activeDeadlineSeconds"`
			BackoffLimit          *int32 `yaml:"backoffLimit"`
			Template              struct {
				Spec struct {
					ActiveDeadlineSeconds *int64 `yaml:"activeDeadlineSeconds"`
					RestartPolicy         string `yaml:"restartPolicy"`
				} `yaml:"spec"`
			} `yaml:"template"`
		} `yaml:"spec"`
	}
	require.NoError(t, yaml.Unmarshal(manifest, &job))
	require.Nil(t, job.Spec.ActiveDeadlineSeconds, "index builds must not be killed by a Job deadline")
	require.Nil(t, job.Spec.Template.Spec.ActiveDeadlineSeconds, "index builds must not be killed by a Pod deadline")
	require.NotNil(t, job.Spec.BackoffLimit)
	require.Zero(t, *job.Spec.BackoffLimit, "dirty concurrent migrations require manual recovery, not retries")
	require.Equal(t, "Never", job.Spec.Template.Spec.RestartPolicy)
}

func TestKubernetesMigrationLifecycle(t *testing.T) {
	tests := []struct {
		name          string
		jobState      string
		conditions    string
		waitSeconds   string
		pollFails     bool
		lookupFails   bool
		wantSuccess   bool
		wantMigration bool
		wantDelete    bool
		wantTimeout   string
		wantPolls     int
		wantMessage   string
	}{
		{name: "default_wait", wantSuccess: true, wantMigration: true, wantTimeout: "3600s", wantPolls: 1},
		{name: "configured_wait", waitSeconds: "7200", wantSuccess: true, wantMigration: true, wantTimeout: "7200s", wantPolls: 1},
		{name: "pending_then_complete", conditions: "|;True|", wantSuccess: true, wantMigration: true, wantTimeout: "3600s", wantPolls: 2},
		{name: "shared_time_budget", conditions: "False|False;True|False", waitSeconds: "5", wantSuccess: true, wantMigration: true, wantTimeout: "5s", wantPolls: 2},
		{name: "completed_job", jobState: "dataflux-db|True|", wantSuccess: true, wantMigration: true, wantDelete: true, wantTimeout: "3600s", wantPolls: 1},
		{name: "completed_job_then_failure", jobState: "dataflux-db|True|", conditions: "|True", wantMigration: true, wantDelete: true, wantTimeout: "3600s", wantPolls: 1, wantMessage: "Failed=True"},
		{name: "completed_job_then_timeout", jobState: "dataflux-db|True|", conditions: "|", waitSeconds: "1", wantMigration: true, wantDelete: true, wantTimeout: "1s", wantPolls: 1, wantMessage: "等待超时"},
		{name: "pending_job", jobState: "dataflux-db||", wantMessage: "已保留"},
		{name: "running_job", jobState: "dataflux-db|False|", wantMessage: "已保留"},
		{name: "failed_job", jobState: "dataflux-db||", wantMessage: "dirty"},
		{name: "deleting_job", jobState: "dataflux-db|True|2026-11-10T10:00:00Z", wantMessage: "已保留"},
		{name: "running_job_times_out", conditions: "|", waitSeconds: "1", wantMigration: true, wantTimeout: "1s", wantPolls: 1, wantMessage: "等待超时"},
		{name: "poll_lookup_failure", pollFails: true, wantMigration: true, wantTimeout: "3600s", wantPolls: 1, wantMessage: "读取 PostgreSQL migration Job 状态失败"},
		{name: "job_lookup_failure", lookupFails: true},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			environment := map[string]string{
				"TEST_JOB_STATE":      testCase.jobState,
				"TEST_JOB_CONDITIONS": testCase.conditions,
				"TEST_POLL_FAILS":     fmt.Sprint(testCase.pollFails),
				"TEST_LOOKUP_FAILS":   fmt.Sprint(testCase.lookupFails),
			}
			configuration := ""
			if testCase.waitSeconds != "" {
				configuration = "MIGRATION_WAIT_TIMEOUT_SECONDS=" + testCase.waitSeconds + "\n"
			}
			output, commands, manifests, err := runDeployment(t, configuration, environment)
			if testCase.wantSuccess {
				require.NoError(t, err, "%s", output)
			} else {
				require.Error(t, err, "%s", output)
			}
			require.Equal(t, testCase.wantSuccess, strings.Contains(manifests, "kind: Deployment\n"), "%s", commands)
			require.Equal(t, testCase.wantSuccess, strings.Contains(manifests, "kind: DaemonSet\n"), "%s", commands)
			deleteCount := 0
			if testCase.wantDelete {
				deleteCount = 1
			}
			require.Equal(t, deleteCount, strings.Count(commands, "delete job dataflux-db "), "%s", commands)
			require.Equal(t, testCase.wantMigration, strings.Contains(manifests, "image: test-registry/dataflux/migrate:review-tag"), "%s", commands)
			pollPrefix := "get job dataflux-db --namespace=dataflux --request-timeout="
			var timeouts []time.Duration
			for _, line := range strings.Split(commands, "\n") {
				if strings.HasPrefix(line, pollPrefix) {
					timeout, err := time.ParseDuration(strings.Fields(strings.TrimPrefix(line, pollPrefix))[0])
					require.NoError(t, err)
					timeouts = append(timeouts, timeout)
				}
			}
			require.Len(t, timeouts, testCase.wantPolls, "%s", commands)
			if len(timeouts) > 0 {
				budget, err := time.ParseDuration(testCase.wantTimeout)
				require.NoError(t, err)
				require.GreaterOrEqual(t, timeouts[0], budget-time.Second)
				for _, timeout := range timeouts {
					require.Positive(t, timeout)
					require.LessOrEqual(t, timeout, budget)
				}
				if len(timeouts) > 1 {
					require.Less(t, timeouts[len(timeouts)-1], timeouts[0], "polling must share one total timeout")
				}
			}
			require.NotContains(t, commands, "wait --for=condition=complete job/dataflux-db ")
			if testCase.wantMessage != "" {
				require.Contains(t, output, testCase.wantMessage)
			}
		})
	}
}

func TestKubernetesMigrationWaitValidation(t *testing.T) {
	for _, waitSeconds := range []string{"''", "0", "-1", "1.5", "5m", "01", "invalid"} {
		t.Run(waitSeconds, func(t *testing.T) {
			t.Parallel()
			output, commands, manifests, err := runDeployment(t, "MIGRATION_WAIT_TIMEOUT_SECONDS="+waitSeconds+"\n", nil)
			require.Error(t, err, "%s", output)
			require.Contains(t, output, "MIGRATION_WAIT_TIMEOUT_SECONDS")
			require.Empty(t, commands, "invalid timeout must be rejected before contacting the cluster")
			require.Empty(t, manifests)
		})
	}
}

func TestKubernetesMigrationFailedCondition(t *testing.T) {
	tests := []struct {
		name       string
		conditions string
		wantPolls  int
	}{
		{name: "already_failed", conditions: "|True", wantPolls: 1},
		{name: "pending_then_failed", conditions: "|;|True", wantPolls: 2},
		{name: "false_then_failed", conditions: "False|False;False|True", wantPolls: 2},
		{name: "failure_takes_precedence", conditions: "True|True", wantPolls: 1},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			output, commands, manifests, err := runDeployment(t, "", map[string]string{
				"TEST_JOB_CONDITIONS": testCase.conditions,
			})
			require.Error(t, err, "%s", output)
			require.Contains(t, output, "Failed=True")
			require.Contains(t, output, "migration test logs")
			require.Contains(t, output, "已保留")
			require.Equal(t, testCase.wantPolls, strings.Count(commands, "get job dataflux-db --namespace=dataflux --request-timeout="))
			require.NotContains(t, commands, "wait --for=condition=complete job/dataflux-db ")
			require.NotContains(t, commands, "delete job dataflux-db ")
			require.NotContains(t, manifests, "kind: Deployment\n")
			require.NotContains(t, manifests, "kind: DaemonSet\n")
		})
	}
}

func TestManifestS3Configuration(t *testing.T) {
	t.Run("disabled_by_default", func(t *testing.T) {
		t.Parallel()
		output, commands, manifests, err := runDeployment(t, "", nil)
		require.NoError(t, err, "%s", output)
		require.Contains(t, commands, "create configmap dataflux-manifest-s3 ")
		require.Contains(t, commands, "--from-literal=bucket= ")
		// ACL 未在 .env 中定义时取默认 public-read，与 manifest_store.go 的
		// 服务端默认值一致：下载直链不需要额外配置 bucket policy。
		require.Contains(t, commands, "--from-literal=acl=public-read ")
		require.Contains(t, manifests, "kind: ConfigMap\n")
	})

	t.Run("enabled", func(t *testing.T) {
		t.Parallel()
		configuration := strings.Join([]string{
			"MANIFEST_S3_BUCKET=dataflux-manifests",
			"MANIFEST_S3_ENDPOINT=https://s3.example.com",
			"MANIFEST_S3_PUBLIC_BASE_URL=https://cdn.example.com/manifests",
			"MANIFEST_S3_ACCESS_KEY=ak",
			"MANIFEST_S3_SECRET_KEY=sk",
			"MANIFEST_S3_ACL=",
			"",
		}, "\n")
		output, commands, _, err := runDeployment(t, configuration, nil)
		require.NoError(t, err, "%s", output)
		require.Contains(t, commands, "--from-literal=bucket=dataflux-manifests ")
		require.Contains(t, commands, "--from-literal=endpoint=https://s3.example.com ")
		require.Contains(t, commands, "--from-literal=public-base-url=https://cdn.example.com/manifests ")
		// 显式空 ACL 必须原样写入，表示不发 ACL 头。
		require.Contains(t, commands, "--from-literal=acl= ")
		require.Contains(t, commands, "--from-literal=manifest-s3-access-key=ak ")
		require.Contains(t, commands, "--from-literal=manifest-s3-secret-key=sk ")
	})

	t.Run("bucket_without_public_base_url_fails_before_cluster", func(t *testing.T) {
		t.Parallel()
		output, commands, manifests, err := runDeployment(t, "MANIFEST_S3_BUCKET=dataflux-manifests\n", nil)
		require.Error(t, err, "%s", output)
		require.Contains(t, output, "MANIFEST_S3_PUBLIC_BASE_URL")
		require.Empty(t, commands, "invalid S3 configuration must be rejected before contacting the cluster")
		require.Empty(t, manifests)
	})

	t.Run("empty_endpoint_uses_aws_default", func(t *testing.T) {
		t.Parallel()
		configuration := strings.Join([]string{
			"MANIFEST_S3_BUCKET=dataflux-manifests",
			"MANIFEST_S3_PUBLIC_BASE_URL=https://dataflux-manifests.s3.amazonaws.com",
			"",
		}, "\n")
		output, commands, _, err := runDeployment(t, configuration, nil)
		require.NoError(t, err, "%s", output)
		// Native AWS S3 omits the endpoint; the server falls back to the SDK
		// default endpoint.
		require.Contains(t, commands, "--from-literal=endpoint= ")
	})
}

func runDeployment(t *testing.T, configuration string, environment map[string]string, args ...string) (string, string, string, error) {
	t.Helper()
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "deploy", "k8s"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "bin"), 0o755))
	paths, err := filepath.Glob(filepath.Join("..", "..", "deploy", "k8s", "*.yaml"))
	require.NoError(t, err)
	paths = append(paths, filepath.Join("..", "..", "deploy", "deploy.sh"))
	for _, sourcePath := range paths {
		content, err := os.ReadFile(sourcePath)
		require.NoError(t, err)
		relativePath, err := filepath.Rel(filepath.Join("..", ".."), sourcePath)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(root, relativePath), content, 0o644))
	}
	config := `IMAGE_PREFIX=test-registry/dataflux
IMAGE_TAG=review-tag
NAMESPACE=dataflux
BUILD=false
PG_DSN=postgres://test:unused@localhost/test
REDIS_ADDR=localhost:6379
RCLONE_PASS=unused
IAM_CLIENT_ID=test
IAM_CLIENT_SECRET=unused
`
	require.NoError(t, os.WriteFile(filepath.Join(root, "deploy", ".env"), []byte(config+configuration), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(root, "bin", "kubectl"), []byte(fakeKubectl), 0o755))
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, "bash", append([]string{filepath.Join(root, "deploy", "deploy.sh"), "--mode=k8s"}, args...)...)
	command.Env = []string{
		"PATH=" + filepath.Join(root, "bin") + string(os.PathListSeparator) + os.Getenv("PATH"),
		"TEST_COMMAND_LOG=" + filepath.Join(root, "commands.log"),
		"TEST_MANIFEST_LOG=" + filepath.Join(root, "manifests.log"),
	}
	for key, value := range environment {
		command.Env = append(command.Env, key+"="+value)
	}
	output, runError := command.CombinedOutput()
	require.NoError(t, ctx.Err(), "deployment test exceeded its execution deadline")
	readLog := func(name string) string {
		content, err := os.ReadFile(filepath.Join(root, name))
		if os.IsNotExist(err) {
			return ""
		}
		require.NoError(t, err)
		return string(content)
	}
	return string(output), readLog("commands.log"), readLog("manifests.log"), runError
}

const fakeKubectl = `#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$*" >> "${TEST_COMMAND_LOG}"
case "$*" in
  'version --client') printf 'test-client\n' ;;
  'cluster-info'|'label node '*|'rollout status daemonset/rclone-worker '*) ;;
  'config current-context') printf 'test-context\n' ;;
  'create secret generic '*) printf 'kind: Secret\n' ;;
  'create configmap '*) printf 'kind: ConfigMap\n' ;;
  'apply -f -') cat >> "${TEST_MANIFEST_LOG}" ;;
  'apply -f '*) ;;
  'get job dataflux-db '*)
    if [[ " $* " == *' --ignore-not-found '* ]]; then
      [[ "${TEST_LOOKUP_FAILS:-false}" != true ]] || exit 1
      printf '%s' "${TEST_JOB_STATE:-}"
    else
      [[ "${TEST_POLL_FAILS:-false}" != true ]] || exit 1
      [[ "$*" == *'@.type=="Failed"'* ]] || exit 2
      poll_index=0
      poll_file="${TEST_COMMAND_LOG}.polls"
      if [[ -f "${poll_file}" ]]; then
        read -r poll_index < "${poll_file}"
      fi
      IFS=';' read -ra conditions <<< "${TEST_JOB_CONDITIONS:-True|}"
      last_index=$((${#conditions[@]} - 1))
      if (( poll_index > last_index )); then
        poll_index="${last_index}"
      fi
      printf '%s' "${conditions[${poll_index}]}"
      printf '%s\n' "$((poll_index + 1))" > "${poll_file}"
    fi
    ;;
  'delete job dataflux-db '*)
    [[ "${TEST_JOB_STATE:-}" == 'dataflux-db|True|' ]]
    ;;
  'wait --for=condition=complete job/dataflux-db '*)
    printf 'complete-only migration waits cannot detect Failed=True\n' >&2
    exit 2
    ;;
  'logs job/dataflux-db '*) printf 'migration test logs\n' ;;
  'wait --for=jsonpath='*) ;;
  'get pods,svc '*) ;;
  'get svc dataflux '*) printf '127.0.0.1' ;;
  *) printf 'unexpected kubectl command: %s\n' "$*" >&2; exit 2 ;;
esac
`

func TestDeploymentOverrides(t *testing.T) {
	output, commands, manifests, err := runDeployment(t, "IAM_TENANT_ID=tenant42\nRCLONE_NODES=old\n", nil,
		"--namespace=df-test", "--nodes=worker-a", "--tag=release-1")
	require.NoError(t, err, output)
	require.Contains(t, commands, "label node worker-a dataflux.io/rclone=true")
	require.Contains(t, commands, "DATAFLUX_IAM_TENANT_ID=tenant42")
	require.Contains(t, commands, "get job dataflux-db --namespace=df-test")
	require.Contains(t, manifests, "kind: Namespace\nmetadata:\n  name: df-test")
	require.NotContains(t, manifests, "\n  namespace: dataflux")
	require.Contains(t, manifests, "dataflux.df-test.svc.cluster.local:9090")
	for _, image := range []string{"server", "agent", "migrate"} {
		require.Contains(t, manifests, "image: test-registry/dataflux/"+image+":release-1")
	}
}

func TestInvalidDeploymentStopsBeforeClusterAccess(t *testing.T) {
	for _, config := range []string{"NAMESPACE=bad/name\n", "IAM_CLIENT_SECRET=CHANGEME\n", "IMAGE_TAG=\n"} {
		_, commands, _, err := runDeployment(t, config, nil)
		require.Error(t, err)
		require.Empty(t, commands)
	}
}

func TestMakeLocalBindings(t *testing.T) {
	dir := t.TempDir()
	makefile, err := os.ReadFile("../../Makefile")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "Makefile"), makefile, 0600))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "deploy/local"), 0700))
	stub := "#!/bin/sh\necho \"$GRPC_BIND_IP $PORT $1\"\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "deploy/local/up.sh"), []byte(stub), 0700))
	for _, ip := range []string{"", "10.9.8.72", "127.0.0.1"} {
		args := []string{"-s", "--no-print-directory", "local", "PORT=443"}
		want, httpIP := "0.0.0.0", "0.0.0.0"
		if ip != "" {
			httpIP = "127.0.0.1"
			args = append(args, "GRPC_BIND_IP="+ip, "BIND_IP="+httpIP)
			want = ip
		}
		cmd := exec.Command("make", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GRPC_BIND_IP=", "BIND_IP=")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		require.Equal(t, want+" 443 --addr="+httpIP, strings.TrimSpace(string(out)))
	}
}
