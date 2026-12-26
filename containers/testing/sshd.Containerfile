# sshd exposed over skirt for testing
FROM skirt:base

RUN apt-get update && apt-get install -y --no-install-recommends \
    openssh-server \
    && rm -rf /var/lib/apt/lists/*

# bake host keys into the image so they don't change on every run.
RUN ssh-keygen -A

COPY containers/testing/sshd/sshd.conf /etc/ssh/sshd_config.d/skirt.conf
COPY containers/testing/sshd/entrypoint.sh /usr/local/bin/skirt-sshd-entrypoint
RUN chmod +x /usr/local/bin/skirt-sshd-entrypoint

# login password; override at run time with -e SSHD_PASSWORD=...
ENV SSHD_PASSWORD=skirt

ENTRYPOINT ["skirt-sshd-entrypoint"]
