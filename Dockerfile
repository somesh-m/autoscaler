# syntax=docker/dockerfile:1
FROM rust:1.99-slim-trixie AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src src
# The cache mounts are not part of the image, so copy the binary out of target.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo build --release --locked --bin clickhouse-autoscaler \
    && cp target/release/clickhouse-autoscaler /clickhouse-autoscaler

FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /clickhouse-autoscaler /clickhouse-autoscaler
ENTRYPOINT ["/clickhouse-autoscaler"]
