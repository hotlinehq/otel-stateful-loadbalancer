# syntax=docker/dockerfile:1
#
# The otelcol-stateful-loadbalancer image: an OpenTelemetry Collector with
# the components a load-balancing tier uses and this repository's exporter,
# built from distro/manifest.yaml. It compiles
# nothing: it copies the finished Linux programs, one per platform, as
# Hotline's image does. Build the programs first, then the image, from the
# root of the repository:
#
#   GOARCH=amd64 make collector && GOARCH=arm64 make collector && make image
#
# Google's distroless static image: CA bundle, time zone data and the
# nonroot user, with no shell and no package manager. Dependabot keeps the
# pinned digest up to date.
FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
ARG TARGETARCH
COPY --chmod=755 dist/linux_${TARGETARCH}/otelcol-stateful-loadbalancer /otelcol-stateful-loadbalancer
COPY distro/config.yaml /etc/otelcol-stateful-loadbalancer/config.yaml
USER 65532:65532
# OTLP over gRPC and HTTP.
EXPOSE 4317 4318
ENTRYPOINT ["/otelcol-stateful-loadbalancer"]
CMD ["--config", "/etc/otelcol-stateful-loadbalancer/config.yaml"]
