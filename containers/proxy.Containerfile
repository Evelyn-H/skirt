# socks5 proxy. `skirt proxy` is not implemented yet, so this image
# currently exits with "proxy is not implemented yet".
# build: podman build -f containers/proxy.Containerfile -t skirt:proxy .
# run:   podman run --rm -p 1080:1080 skirt:proxy

FROM skirt:base

EXPOSE 1080

CMD ["skirt", "proxy", "--listen", "0.0.0.0:1080"]
