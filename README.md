# skirt

a tunnel and socks5 proxy over [veilid](https://veilid.com).

skirt gives a local service an address that any skirt client can reach through the veilid network, without a public ip, a port forward, or a vpn.


## status

0.0.1, alpha. api and wire format may change without notice.

working today:

- `serve`: expose local tcp services over skirt.
- `tunnel`: forward a local port to a remote service's address.
- `config`: manage saved services and tunnels.

planned but not yet built: 
  - `proxy`: socks5 proxy
  - UDP support

## install

if you already have rust/cargo (1.95 or newer) installed locally, all you need is:
```bash
cargo install skirt
```

if you need help installing rust, see: https://rust-lang.org/tools/install/


alternatively with [podman](https://podman.io/docs/installation) or [docker](https://docs.docker.com/desktop/) installed you can also use the provided container for running a skirt proxy.
(not implemented yet, see status above)

```bash
podman compose up proxy  # if using podman
docker compose up proxy  # if using docker
```

## quick start

expose a local port over an ephemeral skirt service:  
(note: this will generate a single-use skirt address that changes each time you run this!)

```bash
skirt serve 127.0.0.1:9000
```

connecting to a remote skirt service is just as easy:

```bash
skirt tunnel <address>  # listens on 127.0.0.1:8080 by default
```

or using a custom local port:

```bash
skirt tunnel --local 127.0.0.1:4242 <address>
```

## configuration

if you intend to run long-lived services over skirt you'll likely want to configure them to be persistent.
you can manage your local configurations with `skirt config`.

for example, to set up a persistent service hosted on `127.0.0.1:8096` you would run:

```bash
skirt config service new my-service 127.0.0.1:8096
skirt serve  # runs all saved local services
```

this will print the skirt address you can then access through any skirt client.
addresses always look like `<base32>.vld0.skirt`.

to set up a persistent tunnel as a client the process is very similar:

```bash
skirt config tunnel new my-tunnel 127.0.0.1:4242 <address>
skirt tunnel  # runs all saved tunnels
```

### file locations
config files are stored in the platform config directory (`~/.config/skirt` on linux and macos, `%APPDATA%\skirt` on windows). 
the veilid node also stores cached data in the platform cache directory (`~/.cache/skirt` on linux and macos, `%LOCALAPPDATA%\skirt` on windows).

these defaults can be overridden with:
- `-c <DIR>` command line flag or `SKIRT_CONFIG` environment variable for the config directory
- `SKIRT_CACHE` environment variable for cache directory


note: the `identities.toml` file in your config folder should always be kept secret! 
do not share it with anyone or they will be able to take control of your service address.

## security

this is an early alpha. don't use this in production or to expose anything sensitive unless you're feeling particularly brave.
that said, everything uses veilid encryption and private routing under the hood.

for more details, see:
 - https://veilid.com/documentation/cryptography/
 - https://veilid.com/documentation/private-routing/

godspeed. may your network traffic always be secure and anonymous.
