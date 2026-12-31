#!/usr/bin/env bash
set -euo pipefail
package_version=

info() { printf '[dmctl-install] %s\n' "$*"; }
warn() { printf '[dmctl-install] 警告：%s\n' "$*" >&2; }
error() { printf '[dmctl-install] 错误：%s\n' "$*" >&2; exit 2; }

usage() {
  printf '%s\n' '用法：bash install.sh [install|uninstall]' \
    '默认安装最新版；指定版本时，使用该版本目录中的 install.sh。' \
    'DMCTL_INSTALL_DIR 可指定安装或卸载目录。' \
    '卸载会删除二进制、~/.dmctl 配置和本脚本管理的 PATH/补全配置。'
}

[[ $# -le 1 ]] || { usage >&2; exit 2; }
action=${1:-install}
case $action in
  -h|--help) usage; exit 0;;
  install|uninstall) ;;
  *) error "未知操作：$action";;
esac
[[ -n ${HOME:-} && $HOME != / ]] || error 'HOME 必须指向用户目录'

find_installed_path() {
  local directory found
  if [[ -n ${DMCTL_INSTALL_DIR:-} ]]; then
    printf '%s\n' "$DMCTL_INSTALL_DIR"
    return
  fi
  for directory in "$HOME/.local/bin" /usr/local/bin "${GOPATH:-$HOME/go}/bin"; do
    if [[ -f $directory/dmctl || -L $directory/dmctl ]]; then
      printf '%s\n' "$directory"
      return
    fi
  done
  found=$(type -P dmctl 2>/dev/null || true)
  [[ -z $found ]] || dirname "$found"
  return 0
}

clean_profile() {
  local profile=$1 temporary
  [[ -f $profile ]] || return 0
  grep -Eq '^# (>>> dmctl installer >>>|<<< dmctl installer <<<)$' "$profile" || return 0
  temporary=$(mktemp "${profile}.dmctl.XXXXXXXX")
  if ! awk '
    $0 == "# >>> dmctl installer >>>" { if (inside) exit 1; inside = 1; next }
    $0 == "# <<< dmctl installer <<<" { if (!inside) exit 1; inside = 0; next }
    !inside { print }
    END { if (inside) exit 1 }
  ' "$profile" > "$temporary"; then
    rm -f -- "$temporary"
    error "无法识别 $profile 中的 dmctl 配置块，已保留原文件"
  fi
  cat "$temporary" > "$profile"
  rm -f -- "$temporary"
}

if [[ $action == uninstall ]]; then
  destination=$(find_installed_path)
  if [[ -n $destination && ( -e $destination/dmctl || -L $destination/dmctl ) ]]; then
    [[ ! -d $destination/dmctl ]] || error "卸载目标是目录，拒绝删除：$destination/dmctl"
    if [[ -w $destination ]]; then
      rm -f -- "$destination/dmctl"
    else
      command -v sudo >/dev/null || error "无权删除 $destination/dmctl，请使用有权限的账户卸载"
      sudo rm -f -- "$destination/dmctl"
    fi
    info "已删除 $destination/dmctl"
  else
    info '未找到已安装的 dmctl，继续清理本地配置'
  fi
  for profile in "$HOME/.bashrc" "$HOME/.bash_profile" "$HOME/.bash_login" "$HOME/.profile" "$HOME/.zshrc" "${ZDOTDIR:-$HOME}/.zshrc"; do
    clean_profile "$profile"
  done
  rm -f -- "$HOME/.bash_completion.d/dmctl" "$HOME/.zsh/completion/_dmctl" "${ZDOTDIR:-$HOME}/.zsh/completion/_dmctl"
  rm -rf -- "$HOME/.dmctl"
  info 'dmctl 已卸载，配置、登录凭据和本脚本管理的补全/PATH 配置已清理'
  info '当前终端可能仍保留补全和命令缓存，请重新打开终端'
  exit 0
fi

: "${DMCTL_RELEASE_BASE:=https://downloads.example.com/dmctl/prod}"
[[ $DMCTL_RELEASE_BASE =~ ^https://[^/?#@[:space:]]+/[^?#[:space:]]*$ && ${DMCTL_RELEASE_BASE%/} == */prod ]] || error '发布地址必须是以 /prod 结尾的 HTTPS 地址'
case $(uname -s) in Linux) os=linux;; Darwin) os=darwin;; *) error '仅支持 Linux 和 macOS';; esac
case $(uname -m) in x86_64) arch=amd64;; arm64|aarch64) arch=arm64;; *) error '不支持当前 CPU 架构';; esac
if [[ $os == darwin && $arch == amd64 && $(sysctl -n sysctl.proc_translated 2>/dev/null || true) == 1 ]]; then
  arch=arm64
fi
command -v curl >/dev/null || error '请先安装 curl'
destination=${DMCTL_INSTALL_DIR:-"$HOME/.local/bin"}
[[ ! -d $destination/dmctl ]] || error '安装目标是目录'
mkdir -p "$destination"
stage=$(mktemp -d "$destination/.dmctl-install.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT

download() {
  local url=$1 target=$2 status
  if ! status=$(curl -q --proto '=https' --connect-timeout 10 --max-time 120 -sS "$url" -o "$target" -w '%{http_code}'); then
    error '下载失败，请检查网络连接后重试'
  fi
  [[ $status == 200 ]] || error "下载返回了非预期状态：$status"
}

version=${VERSION:-$package_version}
if [[ -z $version ]]; then
  download "${DMCTL_RELEASE_BASE%/}/latest/version" "$stage/version"
  [[ $(wc -c < "$stage/version") -le 65 ]] || error '最新版版本信息过长'
  version=$(cat "$stage/version")
fi
[[ $version =~ ^[A-Za-z0-9][A-Za-z0-9._+-]{0,63}$ && $version != local ]] || error '版本名须为 1–64 个字母、数字、点、下划线、加号或连字符，且不能为 local'
file="dmctl-$os-$arch"
base="${DMCTL_RELEASE_BASE%/}/$version"
for item in "$file" "$file.sha256"; do download "$base/$item" "$stage/$item"; done
read -r expected rest < "$stage/$file.sha256"
[[ $expected =~ ^[a-fA-F0-9]{64}$ && $rest == "$file" ]] || error '校验文件格式不正确'
if command -v sha256sum >/dev/null; then hash=$(sha256sum "$stage/$file"); else hash=$(shasum -a 256 "$stage/$file"); fi
[[ ${hash%% *} == "$expected" ]] || error 'SHA-256 校验失败，原安装未修改'
chmod 0755 "$stage/$file"
mv -f "$stage/$file" "$destination/dmctl"

shell_name=${SHELL:-bash}
shell_name=${shell_name##*/}
completion=
profile=
case ${shell_name:-bash} in
  zsh)
    profile="${ZDOTDIR:-$HOME}/.zshrc"
    completion="${ZDOTDIR:-$HOME}/.zsh/completion/_dmctl"
    shell_name=zsh;;
  bash)
    profile="$HOME/.bashrc"
    completion="$HOME/.bash_completion.d/dmctl";;
  *) warn "未自动配置 $shell_name，请手动将 $destination 加入 PATH，并运行 dmctl completion --help 配置补全";;
esac
if [[ -n $completion ]]; then
  if "$destination/dmctl" completion "$shell_name" > "$stage/completion" 2>/dev/null; then
    mkdir -p "$(dirname "$completion")"
    cp "$stage/completion" "$completion"
  else
    warn '自动配置补全失败，可运行 dmctl completion --help 手动配置'
    completion=
  fi
fi
if [[ -n $profile ]]; then
  profiles=("$profile")
  if [[ $shell_name == bash ]]; then
    login_profile="$HOME/.bash_profile"
    for candidate in "$HOME/.bash_profile" "$HOME/.bash_login" "$HOME/.profile"; do
      if [[ -f $candidate && -r $candidate ]]; then login_profile=$candidate; break; fi
    done
    profiles+=("$login_profile")
  fi
  for startup_profile in "${profiles[@]}"; do
    mkdir -p "$(dirname "$startup_profile")"
    clean_profile "$startup_profile"
    if [[ -s $startup_profile && $(tail -c 1 "$startup_profile" | wc -l) -eq 0 ]]; then printf '\n' >> "$startup_profile"; fi
    {
      printf '%s\n' '# >>> dmctl installer >>>'
      printf 'case ":$PATH:" in *:%q:*) ;; *) export PATH=%q:"$PATH" ;; esac\n' "$destination" "$destination"
      if [[ -n $completion && $shell_name == bash ]]; then
        printf 'if [ -n "${BASH_VERSION:-}" ]; then\n  [ ! -r %q ] || . %q\nfi\n' "$completion" "$completion"
      elif [[ -n $completion ]]; then
        printf 'fpath=(%q $fpath); autoload -Uz compinit && compinit\n' "$(dirname "$completion")"
      fi
      printf '%s\n' '# <<< dmctl installer <<<'
    } >> "$startup_profile"
  done
fi
mkdir -p -m 700 "$HOME/.dmctl"
{
  printf 'case ":$PATH:" in *:%q:*) ;; *) export PATH=%q:"$PATH" ;; esac\n' "$destination" "$destination"
  printf 'if [ -n "${ZSH_VERSION:-}" ]; then\n'
  printf '  autoload -Uz compinit && compinit && eval "$(%q completion zsh)"\n' "$destination/dmctl"
  printf 'elif [ -n "${BASH_VERSION:-}" ]; then\n'
  cat <<'ENV'
  if ! declare -F _get_comp_words_by_ref >/dev/null 2>&1; then
    for dmctl_completion in /usr/share/bash-completion/bash_completion /etc/bash_completion /opt/homebrew/etc/profile.d/bash_completion.sh /usr/local/etc/profile.d/bash_completion.sh /opt/homebrew/etc/bash_completion /usr/local/etc/bash_completion; do
      if [ -r "$dmctl_completion" ]; then
        . "$dmctl_completion"
        break
      fi
    done
    unset dmctl_completion
  fi
ENV
  printf '  eval "$(%q completion bash)"\n' "$destination/dmctl"
  printf 'fi\n'
} > "$stage/env"
mv -f "$stage/env" "$HOME/.dmctl/env"
info "dmctl $version 安装成功，运行 dmctl login 开始使用"
