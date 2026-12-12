FROM rust:1.100-slim-bookworm AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY web ./web
RUN cargo build --release --locked --bin stream-engine

FROM debian:bookworm-slim
RUN useradd --system --uid 10001 streamengine
USER streamengine
COPY --from=builder /app/target/release/stream-engine /usr/local/bin/stream-engine
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/stream-engine"]
CMD ["serve", "--bind", "0.0.0.0:8080", "--token-env", "STREAM_ENGINE_TOKEN"]

