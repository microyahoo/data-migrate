package testenv

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// runCommand 运行命令并返回合并后的 stdout+stderr。
func runCommand(ctx context.Context, name string, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	return string(out), err
}

// rclone 版本与校验和跟 deploy/ci/install-rclone.sh 保持一致，确保 E2E 用的
// rclone 与 CI/生产同版本，并消除对机器上预装 rclone 的依赖。
const (
	rcloneVersion = "1.74.4"
	rcloneSHA256  = "fe435e0c36228e7c2f116a8701f01127bb1f694005fc11d1f27186c8bca4115d"
)

// ensureRclone 确保工作目录下有一个指定版本的 rclone 二进制，返回其绝对路径。
// 已存在且版本正确则直接复用；否则从官方源下载、校验 sha256、解压。
// 参照 deploy/ci/install-rclone.sh 的逻辑。
func (e *LocalEnvironment) ensureRclone(ctx context.Context) (string, error) {
	dest := filepath.Join(e.workDir, "rclone")

	if e.rcloneBinaryIsCurrent(ctx, dest) {
		return dest, nil
	}

	if cached := os.Getenv("E2E_RCLONE_BINARY"); cached != "" {
		path, err := filepath.Abs(cached)
		if err != nil {
			return "", err
		}
		if !e.rcloneBinaryIsCurrent(ctx, path) {
			return "", fmt.Errorf("E2E_RCLONE_BINARY must be executable rclone v%s: %s", rcloneVersion, path)
		}
		return dest, os.Symlink(path, dest)
	}

	url := fmt.Sprintf("http://downloads.example.com/tools/rclone-v%s-linux-amd64.zip", rcloneVersion)
	tmp, err := os.MkdirTemp("", "rclone-dl-*")
	if err != nil {
		return "", fmt.Errorf("create temp dir: %w", err)
	}
	defer os.RemoveAll(tmp)

	archive := filepath.Join(tmp, "rclone.zip")
	if err := downloadFile(ctx, url, archive); err != nil {
		return "", fmt.Errorf("download rclone: %w", err)
	}
	if err := verifySHA256(archive, rcloneSHA256); err != nil {
		return "", fmt.Errorf("verify rclone archive: %w", err)
	}
	// zip 内路径形如 rclone-v<ver>-linux-amd64/rclone
	inner := fmt.Sprintf("rclone-v%s-linux-amd64/rclone", rcloneVersion)
	if err := extractZipEntry(archive, inner, dest); err != nil {
		return "", fmt.Errorf("extract rclone: %w", err)
	}
	return dest, nil
}

// rcloneBinaryIsCurrent 判断 dest 是否已是目标版本的可执行 rclone。
func (e *LocalEnvironment) rcloneBinaryIsCurrent(ctx context.Context, dest string) bool {
	if info, err := os.Stat(dest); err != nil || info.Mode()&0o111 == 0 {
		return false
	}
	out, err := runCommand(ctx, dest, "version")
	if err != nil {
		return false
	}
	// 首行形如 "rclone v1.74.4"
	first := out
	if idx := strings.IndexByte(out, '\n'); idx >= 0 {
		first = out[:idx]
	}
	return strings.TrimSpace(first) == "rclone v"+rcloneVersion
}

func downloadFile(ctx context.Context, url, dest string) error {
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d from %s", resp.StatusCode, url)
	}
	f, err := os.Create(dest)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(f, resp.Body)
	return err
}

func verifySHA256(path, want string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	got := hex.EncodeToString(h.Sum(nil))
	if got != want {
		return fmt.Errorf("sha256 mismatch: got %s want %s", got, want)
	}
	return nil
}

// extractZipEntry 从 zip 中提取单个条目（inner 路径）写到 dest，赋可执行权限。
func extractZipEntry(archive, inner, dest string) error {
	r, err := zip.OpenReader(archive)
	if err != nil {
		return err
	}
	defer r.Close()
	for _, f := range r.File {
		if f.Name != inner {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		defer rc.Close()
		out, err := os.OpenFile(dest, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o755)
		if err != nil {
			return err
		}
		defer out.Close()
		_, err = io.Copy(out, rc)
		return err
	}
	return fmt.Errorf("entry %q not found in archive", inner)
}
