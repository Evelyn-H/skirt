#!/bin/sh
set -eu

export SKIRT_CONFIG=${SKIRT_CONFIG:-/var/lib/skirt-config}
SHARED_DIR=${SHARED_DIR:-/shared}
PAYLOAD_MB=${PAYLOAD_MB:-4}

# fresh services and records every run
rm -rf "$SKIRT_CONFIG" /tmp/skirt-stress
mkdir -p "$SKIRT_CONFIG" "$SHARED_DIR" /tmp/skirt-stress/upload
# nginx workers run unprivileged and must write uploads here
chmod 777 /tmp/skirt-stress/upload
rm -f "$SHARED_DIR/addresses" "$SHARED_DIR/addresses.tmp" \
    "$SHARED_DIR/server.log" "$SHARED_DIR/client.log"

dd if=/dev/urandom of=/tmp/skirt-stress/payload bs=1M count="$PAYLOAD_MB" status=none
sha256sum /tmp/skirt-stress/payload | cut -d' ' -f1 >/tmp/skirt-stress/payload.sha256

nginx -c /etc/nginx/skirt.conf &
NGINX_PID=$!

SERVE_PID=
READY_PID=
cleanup() {
    kill "$NGINX_PID" ${SERVE_PID} ${READY_PID} 2>/dev/null || true
}
trap cleanup EXIT INT TERM

skirt config service new echo 127.0.0.1:19001
skirt config service new file 127.0.0.1:19002
skirt config service new sink 127.0.0.1:19003

skirt serve -v >"$SHARED_DIR/server.log" 2>&1 &
SERVE_PID=$!

# wait until all three services are published, then hand off their addresses
(
    i=0
    while [ "$i" -lt 120 ]; do
        if grep -q '^serving echo:' "$SHARED_DIR/server.log" \
            && grep -q '^serving file:' "$SHARED_DIR/server.log" \
            && grep -q '^serving sink:' "$SHARED_DIR/server.log"; then
            grep '^serving ' "$SHARED_DIR/server.log" \
                | sed 's/^serving \([^:]*\): .* -> \(.*\)$/\1 \2/' \
                >"$SHARED_DIR/addresses.tmp"
            mv "$SHARED_DIR/addresses.tmp" "$SHARED_DIR/addresses"
            exit 0
        fi
        kill -0 "$SERVE_PID" 2>/dev/null || exit 1
        i=$((i + 1))
        sleep 0.5
    done
    echo "timed out waiting for services to start" >&2
    exit 1
) &
READY_PID=$!

wait "$SERVE_PID"
kill "$READY_PID" 2>/dev/null || true
