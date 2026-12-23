FROM rust:1-bookworm AS builder
WORKDIR /build
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /build/target/release/auto-send-paid-bot /usr/local/bin/auto-send-paid-bot
ENV PORT=8000
EXPOSE 8000
CMD ["auto-send-paid-bot"]
