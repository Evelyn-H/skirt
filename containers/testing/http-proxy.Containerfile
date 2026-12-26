# http proxy exposed over skirt for testing
FROM skirt:base

RUN apt-get update && apt-get install -y --no-install-recommends \
    tinyproxy \
    && rm -rf /var/lib/apt/lists/*

COPY containers/testing/http-proxy/tinyproxy.conf /etc/tinyproxy/skirt.conf
COPY containers/testing/http-proxy/entrypoint.sh /usr/local/bin/skirt-http-proxy-entrypoint
RUN chmod +x /usr/local/bin/skirt-http-proxy-entrypoint

ENTRYPOINT ["skirt-http-proxy-entrypoint"]
