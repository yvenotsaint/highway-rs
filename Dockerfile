FROM rust:1.88-slim-bookworm AS builder
WORKDIR /src
COPY . .
RUN cargo build --release -p hw-core -p hw-adapter-sim -p hw-tap

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /src/target/release/hw-core /usr/local/bin/hw-core
COPY --from=builder /src/target/release/hw-adapter-sim /usr/local/bin/hw-adapter-sim
COPY --from=builder /src/target/release/hw-tap /usr/local/bin/hw-tap
COPY deploy/highway.example.toml /etc/highway/highway.toml
EXPOSE 7400
ENTRYPOINT ["hw-core"]
CMD ["--config", "/etc/highway/highway.toml"]
