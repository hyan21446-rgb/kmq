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
# Same layout as the tarball: bin/ launcher, lib/ runtime, admin/ CLI.
COPY target/release/xkafka-broker /opt/xkafka/lib/xkafka-broker
COPY target/release/xkafka-admin /opt/xkafka/admin/xkafka-admin
COPY deploy/packaging/bin/start.sh /opt/xkafka/bin/start.sh
WORKDIR /var/lib/xkafka
EXPOSE 9092 9091
# No shell in distroless: probes are the metrics port's /healthz and
# /readyz, driven by the orchestrator's HTTP health check (K8s) or the
# reverse proxy; docker-compose users see deploy/docker/README notes.
# The launcher bin/start.sh is NOT the entrypoint here — it is a bash
# script and distroless has no shell. Containers pass XKAFKA_ARGS via
# the environment (the broker reads it natively), which is the same
# override channel start.sh gives the environment priority over.
ENTRYPOINT ["/opt/xkafka/lib/xkafka-broker"]
