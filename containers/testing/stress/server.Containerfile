# stress test server: nginx targets exposed over one skirt server
FROM skirt:base

RUN apt-get update && apt-get install -y --no-install-recommends \
    nginx \
    && rm -rf /var/lib/apt/lists/*

COPY containers/testing/stress/server/nginx.conf /etc/nginx/skirt.conf
COPY containers/testing/stress/server/entrypoint.sh /usr/local/bin/skirt-stress-server-entrypoint
RUN chmod +x /usr/local/bin/skirt-stress-server-entrypoint

# payload size in MB for the file target and upload verification
ENV PAYLOAD_MB=4

ENTRYPOINT ["skirt-stress-server-entrypoint"]
