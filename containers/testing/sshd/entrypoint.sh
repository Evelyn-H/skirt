#!/bin/sh
set -eu

# test login password; override with -e SSHD_PASSWORD=... if desired
echo "root:${SSHD_PASSWORD:-skirt}" | chpasswd

# /run is a tmpfs, so this dir is refreshed every start.
mkdir -p /run/sshd

/usr/sbin/sshd -D &

# expose sshd over skirt
exec skirt serve --target 127.0.0.1:2222 -vv
