#!/usr/bin/env bash
# 在 CI 容器里准备 worker 间 SFTP 互连所需的 sshd 与免密 key。
# E2E 的跨 region 用例要求 worker 之间能 SSH 免密互连（见 test/e2e）。
# key 在运行时生成（不固化在镜像层），sshd 允许 root 用该 key 免密登录 localhost。
set -euo pipefail

key="${E2E_SFTP_KEY_FILE:-/root/.ssh/id_rsa}"

mkdir -p /root/.ssh
chmod 700 /root/.ssh

# 生成免密 key（无 passphrase）
if [[ ! -f "${key}" ]]; then
  ssh-keygen -t rsa -b 2048 -N "" -f "${key}" -q
fi

# 自连免密：把公钥加入 authorized_keys
cat "${key}.pub" >> /root/.ssh/authorized_keys
chmod 600 /root/.ssh/authorized_keys
sort -u /root/.ssh/authorized_keys -o /root/.ssh/authorized_keys

# sshd 运行时目录与 host key
mkdir -p /run/sshd
ssh-keygen -A

# 允许 root 用公钥登录（CI 容器内，仅 localhost 自连）
cat >/etc/ssh/sshd_config.d/e2e.conf <<'EOF'
PermitRootLogin prohibit-password
PubkeyAuthentication yes
PasswordAuthentication no
EOF

# 启动 sshd（后台）
/usr/sbin/sshd

# 等待 sshd 就绪并验证免密自连
for i in $(seq 1 10); do
  if ssh -i "${key}" -o BatchMode=yes -o StrictHostKeyChecking=no -o ConnectTimeout=3 \
      root@127.0.0.1 true 2>/dev/null; then
    echo "sshd ready: passwordless root@127.0.0.1 OK"
    exit 0
  fi
  sleep 1
done

echo "sshd did not become ready for passwordless login" >&2
exit 1
