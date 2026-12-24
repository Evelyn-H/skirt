# socks5 proxy
# intended as an easy way for users to run a skirt proxy without needing to install things directly on their machine

FROM skirt:base

EXPOSE 1080

CMD ["skirt", "proxy", "--listen", "0.0.0.0:1080"]
