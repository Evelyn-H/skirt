# stress test client: k6 driving traffic through skirt tunnels
FROM docker.io/grafana/k6:0.57.0 AS k6

FROM skirt:base

COPY --from=k6 /usr/bin/k6 /usr/local/bin/k6
COPY containers/testing/stress/client/stress.js /usr/local/lib/skirt-stress/stress.js
COPY containers/testing/stress/client/entrypoint.sh /usr/local/bin/skirt-stress-client-entrypoint
RUN chmod +x /usr/local/bin/skirt-stress-client-entrypoint

# scenario: burst, download, upload, or all
ENV SCENARIO=all
# requests per scenario
ENV COUNT=8
# vus per scenario
ENV CONCURRENCY=4
# per-request timeout in seconds
ENV TIMEOUT_SECS=30
# payload size in whole MB for download and upload
ENV PAYLOAD_MB=4

ENTRYPOINT ["skirt-stress-client-entrypoint"]
