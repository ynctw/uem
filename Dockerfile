FROM rust:1-slim-bookworm AS builder
WORKDIR /app

COPY Cargo.toml Cargo.lock ./
# Cache dependency build layer
RUN mkdir -p src static \
 && echo "fn main() {}" > src/main.rs \
 && echo "<html></html>" > static/index.html \
 && cargo build --release --locked \
 && rm -rf src static

COPY src ./src
COPY static ./static
RUN touch src/main.rs && cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --create-home uem \
 && mkdir -p /data /scratch /logs /archive \
 && chown -R uem:uem /data /scratch /logs /archive

COPY --from=builder /app/target/release/uem /usr/local/bin/uem
USER uem

ENV UEM_LISTEN_ADDR=0.0.0.0:8090 \
    UEM_DATA_DIR=/data \
    UEM_SCRATCH_DIR=/scratch \
    UEM_LOG_DIR=/logs \
    UEM_ARCHIVE_DIR=/archive \
    UEM_FLUSH_INTERVAL_MINUTES=720 \
    UEM_ARCHIVE_AFTER_DAYS=30

VOLUME ["/data", "/scratch", "/logs", "/archive"]
EXPOSE 8090

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD ["/bin/bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/8090"]

ENTRYPOINT ["/usr/local/bin/uem"]
CMD ["serve"]
