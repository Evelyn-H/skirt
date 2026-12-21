#!/bin/sh
set -eu

# first-boot host keys
if [ ! -f /etc/ssh/ssh_host_ed25519_key ]; then
    ssh-keygen -A
fi

# test login password
echo "root:${SSHD_PASSWORD:-skirt}" | chpasswd

# written at runtime so a stale image can't ship an old config.
# UsePAM no: password auth checks /etc/shadow directly, no PAM stack needed.
mkdir -p /run/sshd /etc/ssh/sshd_config.d
cat > /etc/ssh/sshd_config.d/skirt.conf <<'EOF'
Port 2222
PermitRootLogin yes
PasswordAuthentication yes
UsePAM no
EOF

# -D: run in the foreground (no daemonize fork), & keeps it alive after exec
/usr/sbin/sshd -D &

# expose sshd over skirt. 2222: rootless containers can't bind <1024 without
# CAP_NET_BIND_SERVICE, and this has to work out of the box.
exec skirt serve --target 127.0.0.1:2222
