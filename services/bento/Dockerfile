FROM ghcr.io/warpstreamlabs/bento:v1.23.0@sha256:a5f9ae46fd29216e23004e0ae2c8a606942807a939a60f2b036a746edf8831b1
USER root
RUN mkdir -p /var/lib/watch-tower-bento && chown 10001:10001 /var/lib/watch-tower-bento
COPY --chmod=755 services/bento/start.sh /watch-tower-bento
COPY services/bento/*.yaml /etc/watch-tower-bento/
USER bento
ENTRYPOINT ["/watch-tower-bento"]
