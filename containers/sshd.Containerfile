# sshd exposed over skirt, for testing the tunnel against a real protocol.
# build: podman build -f containers/sshd.Containerfile -t skirt:sshd .
# run:   podman run --rm --name skirt-sshd skirt:sshd
# then read the record key from the logs and, on the host:
#        skirt tunnel <record-key> --listen 127.0.0.1:2222
#        ssh -p 2222 root@127.0.0.1
#
# sshd's port is deliberately not published: it is only reachable over skirt.

FROM skirt:base

RUN apt-get update && apt-get install -y --no-install-recommends \
        openssh-server passwd \
    && rm -rf /var/lib/apt/lists/*

COPY containers/sshd-entrypoint.sh /usr/local/bin/skirt-sshd-entrypoint
RUN chmod +x /usr/local/bin/skirt-sshd-entrypoint

# login password; override at run time with -e SSHD_PASSWORD=...
ENV SSHD_PASSWORD=skirt

ENTRYPOINT ["skirt-sshd-entrypoint"]
