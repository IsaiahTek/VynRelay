# Build stage
FROM rust:1.86-slim-bookworm AS builder

WORKDIR /app

COPY Cargo.toml Cargo.lock* ./
COPY src ./src

RUN cargo build --release --locked || cargo build --release

# Production stage
FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/vynrelay-server /usr/local/bin/vynrelay-server

ENV PORT=3000
ENV PERSISTENCE=memory
# ENV REDIS_URL=redis://localhost:6379
# ENV AUTH_TOKEN=optional_secure_token

EXPOSE 3000

CMD ["vynrelay-server"]
