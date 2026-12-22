FROM node:22-bookworm-slim AS ui-builder

WORKDIR /ui
COPY ui/package.json ui/package-lock.json ./
RUN npm ci
COPY ui ./
RUN npm run build

FROM rust:bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    clang \
    libclang-dev \
    cmake \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Cargo.toml Cargo.lock build.rs ./
COPY vendor ./vendor
COPY src ./src
COPY benches ./benches
COPY proto ./proto
COPY DSL_SPECIFICATION.md ./DSL_SPECIFICATION.md
COPY --from=ui-builder /ui/dist ./ui/dist

RUN cargo build --locked --release --bins

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --shell /bin/bash atlasuri

USER atlasuri
WORKDIR /home/atlasuri

COPY --from=builder /app/target/release/atlasuri /usr/local/bin/atlasuri
COPY --from=builder /app/target/release/atl /usr/local/bin/atl
COPY --from=builder /app/target/release/atlasuri-client /usr/local/bin/atlasuri-client

RUN mkdir -p /home/atlasuri/.atlasuri/data
VOLUME /home/atlasuri/.atlasuri/data

EXPOSE 8080 8081 8090 50051

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/api/status || exit 1

ENTRYPOINT ["atlasuri"]
CMD ["server", "--host", "0.0.0.0", "--port", "8080", "--mcp-port", "8090"]
