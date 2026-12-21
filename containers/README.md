# containers

three images, all built from the repo root so the context has the full
workspace:

    podman build -f containers/Containerfile       -t skirt:base  .
    podman build -f containers/sshd.Containerfile  -t skirt:sshd  .
    podman build -f containers/proxy.Containerfile -t skirt:proxy .

or rebuild + run the sshd image in one step with compose (from the repo root):

    podman compose up --build sshd

the base image is a build-only service in `compose.yml`, so compose builds it
first, then the sshd image, then runs sshd on the host network.

## skirt:base

compiles the `skirt` binary (rust 1.89, edition 2024) into a debian slim
image. veilid state lives in `/var/lib/skirt`, a volume so the node id and
records persist across restarts.

## skirt:sshd

runs sshd on `127.0.0.1:2222` and exposes it over skirt. the port is not
published; it is only reachable through a skirt tunnel.

    podman run --rm --name skirt-sshd -p 5150:5150/tcp -p 5150:5150/udp skirt:sshd

wait for the record key in the logs, then on the host:

    skirt tunnel <record-key> --listen 127.0.0.1:2222
    ssh -p 2222 root@127.0.0.1        # password: skirt (or $SSHD_PASSWORD)

both nodes need working internet: the container and the host are separate
veilid nodes that meet over the dht. veilid listens on 5150 tcp+udp for
node-to-node traffic, so the serve container publishes it with `-p`; without
that the node waits forever for the port.

## caveats

- **keyring needs a secret service.** veilid stores the node's protected secret
  through `keyring-manager` -> d-bus secret service, which a minimal container
  has none of. `connection.rs` has `allow_insecure_fallback: true` commented
  out; a headless container may need it uncommented before protected-store
  writes succeed.
- **glibc must match.** the base image builds on debian bookworm (glibc 2.36)
  and runs on bookworm. a `-slim` rust image is trixie-based (glibc 2.38) and
  produces a binary that won't run here. if you ever want "runs anywhere",
  switch to a fully-static `x86_64-unknown-linux-musl` build (needs clang).

## skirt:proxy

placeholder. `skirt proxy` is not implemented yet, so it exits immediately.
