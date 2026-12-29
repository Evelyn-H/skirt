#!/bin/sh
set -eu

export SKIRT_CONFIG=${SKIRT_CONFIG:-/var/lib/skirt-config}
SHARED_DIR=${SHARED_DIR:-/shared}
WAIT_SECS=${WAIT_SECS:-90}

rm -rf "$SKIRT_CONFIG"
mkdir -p "$SKIRT_CONFIG"

# wait for the server to publish service addresses
i=0
while [ ! -f "$SHARED_DIR/addresses" ]; do
    i=$((i + 1))
    if [ "$i" -gt "$WAIT_SECS" ]; then
        echo "timed out waiting for $SHARED_DIR/addresses" >&2
        exit 1
    fi
    sleep 1
done

address() {
    grep "^$1 " "$SHARED_DIR/addresses" | cut -d' ' -f2
}

skirt config tunnel new echo 127.0.0.1:18080 "$(address echo)"
skirt config tunnel new file 127.0.0.1:18081 "$(address file)"
skirt config tunnel new sink 127.0.0.1:18082 "$(address sink)"

skirt tunnel -v >"$SHARED_DIR/client.log" 2>&1 &
TUNNEL_PID=$!
cleanup() {
    kill "$TUNNEL_PID" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

# wait until every tunnel listener is bound
i=0
while [ "$i" -lt "$WAIT_SECS" ]; do
    if grep -q '^forwarding echo:' "$SHARED_DIR/client.log" \
        && grep -q '^forwarding file:' "$SHARED_DIR/client.log" \
        && grep -q '^forwarding sink:' "$SHARED_DIR/client.log"; then
        break
    fi
    if ! kill -0 "$TUNNEL_PID" 2>/dev/null; then
        echo "tunnel exited before listeners were ready" >&2
        cat "$SHARED_DIR/client.log" >&2
        exit 1
    fi
    i=$((i + 1))
    sleep 1
done
if [ "$i" -ge "$WAIT_SECS" ]; then
    echo "timed out waiting for tunnels" >&2
    exit 1
fi

k6 run /usr/local/lib/skirt-stress/stress.js
