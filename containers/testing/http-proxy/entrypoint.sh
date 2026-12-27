#!/bin/sh
set -eu

# run a tinyproxy locally
tinyproxy -d -c /etc/tinyproxy/skirt.conf &

# and expose it over skirt
exec skirt serve --target 127.0.0.1:8080 -v
