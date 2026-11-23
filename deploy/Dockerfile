# The relay as an image:  make image
#
#   docker compose up -d     (deploy/compose.yaml: the relay, its writer,
#                             NATS and Cassandra; README, "Run with Docker")
#
# One image, three commands: `serve` (the default), `write` and `migrate`;
# every other command of vrelay too (`docker compose exec vrelay /vrelay
# access invite`). The settings are environment variables (spec/config.md).
#
# The image holds one static binary, its licence and the notices of the
# crates it is built from, nothing else: no shell, no system. It keeps no
# data: the events are in Cassandra, the queue in NATS. It runs as the user
# 65532, never root. No agent of the project's monitoring rides with it,
# unlike the images of VLink and VCall: a relay of one's own reports to
# nobody.
FROM scratch
LABEL org.opencontainers.image.title="VRelay" \
      org.opencontainers.image.description="The relay of the Veydan network: vrelay serve, write and migrate" \
      org.opencontainers.image.vendor="Veydan Project" \
      org.opencontainers.image.authors="Veydan Project" \
      org.opencontainers.image.licenses="LicenseRef-PolyForm-Perimeter-1.0.1" \
      org.opencontainers.image.source="https://github.com/veydanproject/Veydan-Relay"
# PolyForm Perimeter 1.0.1: whoever gets the image gets the terms with it.
COPY LICENSE /LICENSE
# The notices of the crates the binary is built from.
COPY THIRD-PARTY-LICENSES.md /THIRD-PARTY-LICENSES.md
COPY dist/vrelay /vrelay
# The WebSockets on every address of the container (a proxy in front, or
# the port published); the rest is the default of spec/config.md.
ENV VRELAY_NET_LISTEN=0.0.0.0:7778
# No transparent huge pages for the allocator: a huge page given back in part
# stays charged whole to the memory limit of the container.
ENV MIMALLOC_ALLOW_THP=0
USER 65532:65532
EXPOSE 7778
ENTRYPOINT ["/vrelay"]
CMD ["serve"]
