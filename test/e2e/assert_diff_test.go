package e2e

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestDiffTree 验证 diffTree 本身：数据同步后的目标端与期望只要在文件数、文件大小、
// 文件内容任一方面不完全一致，就必须报出来。不依赖 E2E 环境，`go test` 即可跑。
func TestDiffTree(t *testing.T) {
	want := map[string]string{
		"a.txt":     "hello\n",
		"sub/b.txt": "world\n",
	}

	cases := []struct {
		name   string
		mutate func(t *testing.T, dir string) // 在完全匹配的目录上制造一处差异
		expect []string                       // diff 中必须出现的片段；nil 表示应完全匹配
	}{
		{name: "exact match", mutate: func(*testing.T, string) {}},
		{
			name:   "missing file",
			mutate: func(t *testing.T, dir string) { must(t, os.Remove(filepath.Join(dir, "sub/b.txt"))) },
			expect: []string{"file count: want 2, got 1", "total bytes: want 12, got 6", "missing file: sub/b.txt"},
		},
		{
			name:   "extra file",
			mutate: func(t *testing.T, dir string) { write(t, dir, "sub/extra.txt", "") },
			expect: []string{"file count: want 2, got 3", "unexpected file: sub/extra.txt"},
		},
		{
			name:   "size differs",
			mutate: func(t *testing.T, dir string) { write(t, dir, "a.txt", "hello world\n") },
			expect: []string{"total bytes: want 12, got 18", "size of a.txt: want 6, got 12", "content of a.txt differs at byte 5"},
		},
		{
			name: "same size, different content",
			// 大小相同、总字节数相同，只能靠内容比对发现。
			mutate: func(t *testing.T, dir string) { write(t, dir, "a.txt", "hellO\n") },
			expect: []string{"content of a.txt differs at byte 4"},
		},
		{
			name:   "truncated file",
			mutate: func(t *testing.T, dir string) { write(t, dir, "sub/b.txt", "") },
			expect: []string{"size of sub/b.txt: want 6, got 0", "content of sub/b.txt differs at byte 0"},
		},
		{
			name: "file renamed",
			// 文件数、总字节数都对，但路径不对。
			mutate: func(t *testing.T, dir string) {
				must(t, os.Rename(filepath.Join(dir, "sub/b.txt"), filepath.Join(dir, "b.txt")))
			},
			expect: []string{"missing file: sub/b.txt", "unexpected file: b.txt"},
		},
		{
			name: "symlink instead of file",
			mutate: func(t *testing.T, dir string) {
				must(t, os.Symlink(filepath.Join(dir, "a.txt"), filepath.Join(dir, "link.txt")))
			},
			expect: []string{"unexpected non-regular entry: link.txt"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for rel, content := range want {
				write(t, dir, rel, content)
			}
			tc.mutate(t, dir)

			diffs, err := diffTree(t, dir, want)
			if err != nil {
				t.Fatal(err)
			}
			if tc.expect == nil {
				if len(diffs) != 0 {
					t.Fatalf("want exact match, got diffs:\n%s", strings.Join(diffs, "\n"))
				}
				return
			}
			joined := strings.Join(diffs, "\n")
			for _, frag := range tc.expect {
				if !strings.Contains(joined, frag) {
					t.Errorf("diff should contain %q, got:\n%s", frag, joined)
				}
			}
		})
	}

	t.Run("missing directory equals empty", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "never-created")
		if diffs, err := diffTree(t, missing, map[string]string{}); err != nil || len(diffs) != 0 {
			t.Fatalf("want match for empty expectation, got diffs=%v err=%v", diffs, err)
		}
		diffs, err := diffTree(t, missing, want)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(strings.Join(diffs, "\n"), "file count: want 2, got 0") {
			t.Fatalf("missing directory should report missing files, got %v", diffs)
		}
	})
}

func write(t *testing.T, dir, rel, content string) {
	t.Helper()
	p := filepath.Join(dir, rel)
	must(t, os.MkdirAll(filepath.Dir(p), 0o755))
	must(t, os.WriteFile(p, []byte(content), 0o644))
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
