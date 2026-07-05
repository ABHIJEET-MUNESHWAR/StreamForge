# syntax=docker/dockerfile:1

# ---- builder ----
FROM rust:1.95-slim AS builder
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config && \
    rm -rf /var/lib/apt/lists/*
COPY . .
RUN cargo build --release -p streamforge-node

# ---- runtime ----
FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/* && \
    useradd --uid 10001 --no-create-home --user-group streamforge
COPY --from=builder /app/target/release/streamforge-node /usr/local/bin/streamforge-node
USER 10001
EXPOSE 8080
ENV STREAMFORGE_HOST=0.0.0.0 STREAMFORGE_PORT=8080 STREAMFORGE_LOG_JSON=1
ENTRYPOINT ["/usr/local/bin/streamforge-node"]
CMD ["serve"]
