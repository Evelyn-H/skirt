# skirt

skirt is a network tunnel over [veilid](https://veilid.com).

traffic over skirt aims to be:
  - private: all data is end-to-end encrypted.
  - anonymous: [veilid's private routing](https://veilid.com/documentation/private-routing/) sends data over multiple hops, much like [tor](https://www.torproject.org/)'s onion routing. the service does not learn who connected. the client does not learn where the service is hosted.
  - secure: the service is authenticated by its public key. only the owner key can publish new routes.

skirt operates at [TCP](https://en.wikipedia.org/wiki/Transmission_Control_Protocol) stream level 
so it can carry a wide range of applications (HTTP servers, chat applications, SSH, ...).
traffic sent over skirt can only reach other skirt services: unlike tor, there is no clearnet exit.

keep in mind: anyone with the address of a skirt service can connect to it!  
skirt does not have any kind of authorization system. 

for more technical details, see: [ARCHITECTURE.md](ARCHITECTURE.md).

## status

skirt is alpha software!  
**do not use this for anything important!**  
no safety guarantees, code has not been audited.   
api and wire format may change without notice.  

the veilid network itself is still maturing too, and this is an attempt to help it get there and explore what it can do. feel free to [open an issue](https://github.com/Evelyn-H/skirt/issues/new) with feedback, feature requests, or bug reports!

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


alternatively you can use [podman](https://podman.io/docs/installation) or [docker](https://docs.docker.com/desktop/)
to run skirt in a container, without installing it (or rust) on your machine locally. to do so you'll need to [download a copy](https://github.com/Evelyn-H/skirt/archive/refs/heads/main.zip) or clone this repository:

```bash
git clone https://github.com/Evelyn-H/skirt
cd skirt
```

then, in the skirt folder, you can run skirt commands in the container like this:

```bash
podman compose run --rm skirt <subcommand>  # if using podman
docker compose run --rm skirt <subcommand>  # if using docker
```

where `<subcommand>` is the skirt subcommand you want to run. 
more details on those in the quickstart below. 
a persistent volume will be kept for your config and veilid node data.

## quickstart

to expose a local port over an ephemeral skirt service:  
(note: this will generate a single-use skirt address that changes each time you run this!)

```bash
skirt serve 9000  # 127.0.0.1:9000; a bare port means localhost
```

connecting to a remote skirt service is just as easy:

```bash
skirt tunnel <address>  # listens on 127.0.0.1:8080 by default
```

or with a custom local port:

```bash
skirt tunnel --local 4242 <address>
```

`--local` sockets accept a bare port, a `host:port`, or an `ip:port`, 
defaults to localhost if no host is given.

## configuration

if you intend to run long-lived services over skirt you'll likely want to configure them to be persistent.
you can manage your local configurations with `skirt config`.

for example, to set up a persistent service hosted on `127.0.0.1:8096` you would run:

```bash
skirt config service new my-service 8096
skirt serve  # runs all saved local services
```

this will print the skirt address you can then access through any skirt client.
addresses always look like `<base32>.vld0.skirt`.

to set up a persistent tunnel as a client the process is very similar:

```bash
skirt config tunnel new my-tunnel 4242 <address>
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

---

may your network traffic always be secure and anonymous <3
