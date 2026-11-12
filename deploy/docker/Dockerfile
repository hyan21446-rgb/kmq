# xkafka runtime image.
#
# Deliberately NOT a builder image: this repo is fully offline (vendored
# deps, --offline builds), and a cargo build inside the container would
# need network access to fetch the toolchain and crates. Build on the
# host (or CI runner) with `scripts/release.sh`, then COPY the binary in.
#
#   docker build -f deploy/docker/Dockerfile -t xkafka:$(git describe --always) .
#   docker run -e XKAFKA_ARGS="--port 9092 --voter 1@broker1:9092 ..." \
#        -v xkafka-data:/var/lib/xkafka -p 9092:9092 -p 9091:9091 xkafka:tag
FROM gcr.io/distroless/cc:latest
COPY target/release/xkafka-broker /bin/xkafka-broker
COPY target/release/xkafka-admin /bin/xkafka-admin
WORKDIR /var/lib/xkafka
EXPOSE 9092 9091
# No shell in distroless: probes are the metrics port's /healthz and
# /readyz, driven by the orchestrator's HTTP health check (K8s) or the
# reverse proxy; docker-compose users see deploy/docker/README notes.
ENTRYPOINT ["/bin/xkafka-broker"]
