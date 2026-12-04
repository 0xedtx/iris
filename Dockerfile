FROM rust:1.100.1-bookworm AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY src ./src
COPY migrations ./migrations
COPY openapi.yaml ./openapi.yaml
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 iris \
    && useradd --uid 10001 --gid iris --no-create-home --shell /usr/sbin/nologin iris \
    && mkdir /lake \
    && chown iris:iris /lake
COPY --from=builder /app/target/release/iris /usr/local/bin/iris
ENV LAKE_ROOT=/lake
USER 10001:10001
WORKDIR /lake
ENTRYPOINT ["iris"]
