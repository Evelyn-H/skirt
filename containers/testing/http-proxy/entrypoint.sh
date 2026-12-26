#!/bin/sh
set -eu

# -d stays in the foreground
tinyproxy -d -c /etc/tinyproxy/skirt.conf &

# expose the proxy over skirt
exec skirt serve --target 127.0.0.1:8080 -v
