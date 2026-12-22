# syntax=docker/dockerfile:1.7

ARG RUST_VERSION=1.98.1

FROM rust:${RUST_VERSION}-bookworm AS build
ARG TARGETARCH
ARG CELLD_PROFILE=release
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN --mount=type=cache,id=celld-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=celld-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=celld-target-${TARGETARCH},target=/src/target,sharing=locked \
    mkdir -p /out && \
    cargo build --profile "${CELLD_PROFILE}" --locked -p celld && \
    install -m 755 "target/${CELLD_PROFILE}/celld" /out/celld

FROM debian:bookworm-slim AS fleet
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl && \
    rm -rf /var/lib/apt/lists/*
COPY LICENSE NOTICE /usr/share/doc/celld/
COPY --from=build /out/celld /usr/local/bin/celld
COPY deploy/fly/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod 755 /usr/local/bin/entrypoint.sh
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]

FROM debian:bookworm-slim AS runner
ARG TARGETARCH
ARG DENO_VERSION=v2.9.8
ARG ESBUILD_VERSION=0.24.2
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      dnsutils \
      iputils-ping \
      jq \
      sip-tester \
      tar \
      unzip && \
    rm -rf /var/lib/apt/lists/*
RUN case "${TARGETARCH}" in \
      amd64) DENO_ARCH="x86_64-unknown-linux-gnu"; ESBUILD_ARCH="linux-x64" ;; \
      arm64) DENO_ARCH="aarch64-unknown-linux-gnu"; ESBUILD_ARCH="linux-arm64" ;; \
      *) echo "unsupported TARGETARCH=${TARGETARCH}" >&2; exit 1 ;; \
    esac && \
    curl -fsSL "https://dl.deno.land/release/${DENO_VERSION}/deno-${DENO_ARCH}.zip" -o /tmp/deno.zip && \
    unzip -q /tmp/deno.zip -d /usr/local/bin && \
    chmod 755 /usr/local/bin/deno && \
    rm -f /tmp/deno.zip && \
    curl -fsSL "https://registry.npmjs.org/@esbuild/${ESBUILD_ARCH}/-/${ESBUILD_ARCH}-${ESBUILD_VERSION}.tgz" -o /tmp/esbuild.tgz && \
    tar -xzf /tmp/esbuild.tgz -C /tmp package/bin/esbuild && \
    install -m 755 /tmp/package/bin/esbuild /usr/local/bin/esbuild && \
    rm -rf /tmp/esbuild.tgz /tmp/package

COPY --from=build /out/celld /usr/local/bin/celld
WORKDIR /app
COPY deploy/fly/worker /app/worker
COPY deploy/fly/suite /app/suite
COPY examples/sip-load-test /app/sip-load-test
COPY examples/sip-common /app/sip-common
COPY examples/sip-call-state/plot_stat.ts /app/sip-call-state/plot_stat.ts

RUN celld --version && deno --version && esbuild --version && sipp -v | head -n 2
CMD ["sleep", "infinity"]
