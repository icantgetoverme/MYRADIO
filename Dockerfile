# syntax=docker/dockerfile:1

FROM rust:1-slim-bookworm AS builder

WORKDIR /app

# Pre-compile dependencies in a cached layer before copying application sources.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src \
    && echo "pub fn _placeholder() {}" > src/lib.rs \
    && echo "fn main() {}" > src/main.rs \
    && cargo build --release --locked \
    && rm -rf src target/release/deps/spotify_radio* target/release/deps/libspotify_radio* target/release/spotify-radio*

# migrations/ is embedded at compile time by sqlx::migrate!("./migrations").
COPY migrations ./migrations
COPY src ./src
RUN touch src/lib.rs src/main.rs \
    && cargo build --release --locked --bin spotify-radio

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        ffmpeg \
        libchromaprint-tools \
        rubberband-cli \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 radio \
    && useradd --system --uid 10001 --gid radio --home-dir /app --no-create-home --shell /usr/sbin/nologin radio

WORKDIR /app

COPY --from=builder /app/target/release/spotify-radio /usr/local/bin/spotify-radio
COPY web /app/web

RUN mkdir -p /app/data /app/hls /app/cache /app/music \
    && chown -R radio:radio /app/data /app/hls /app/cache /app/music

ENV BIND_ADDR=0.0.0.0:8080

EXPOSE 8080

USER radio

CMD ["/usr/local/bin/spotify-radio"]
