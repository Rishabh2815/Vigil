# syntax=docker/dockerfile:1
FROM rust:1.89-slim-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock rustfmt.toml ./
COPY src ./src
COPY static ./static
# tests/ is not needed for the release binaries
RUN cargo build --release --locked --bin vigil --bin vigil-load

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin vigil \
 && mkdir /data && chown vigil /data
COPY --from=build /src/target/release/vigil /src/target/release/vigil-load /usr/local/bin/
USER vigil
ENV VIGIL_ADDR=0.0.0.0:8080 VIGIL_DATA_DIR=/data
VOLUME /data
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=2s --start-period=20s --retries=3 CMD curl -fs http://127.0.0.1:8080/readyz || exit 1
# SIGTERM -> graceful drain + fsync. Use `docker stop -t 30` (default 10 s may be short after a big WAL).
STOPSIGNAL SIGTERM
ENTRYPOINT ["vigil"]
