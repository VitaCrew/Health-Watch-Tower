FROM rust:1.99.1-bookworm AS build
WORKDIR /src
RUN apt-get update && apt-get install -y --no-install-recommends build-essential ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY services/watch-tower-api/Cargo.toml services/watch-tower-api/Cargo.lock services/watch-tower-api/
COPY services/watch-tower-api/src/ services/watch-tower-api/src/
COPY services/watch-tower-core/Cargo.toml services/watch-tower-core/
COPY services/watch-tower-core/src/ services/watch-tower-core/src/
COPY services/watch-tower-core/migrations/ services/watch-tower-core/migrations/
COPY collectors/workout-csv/Cargo.toml collectors/workout-csv/
COPY collectors/workout-csv/src/ collectors/workout-csv/src/
COPY collectors/apple-health-export/Cargo.toml collectors/apple-health-export/
COPY collectors/apple-health-export/src/ collectors/apple-health-export/src/
COPY collectors/fit/Cargo.toml collectors/fit/
COPY collectors/fit/src/ collectors/fit/src/
COPY collectors/reference-catalog/Cargo.toml collectors/reference-catalog/
COPY collectors/reference-catalog/src/ collectors/reference-catalog/src/
RUN cargo build --locked --release --manifest-path services/watch-tower-api/Cargo.toml

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10002 watchtower \
    && useradd --uid 10002 --gid 10002 --no-create-home --shell /usr/sbin/nologin watchtower
COPY --from=build /src/services/watch-tower-api/target/release/watch-tower-api /usr/local/bin/watch-tower-api
ENV HOME=/tmp
USER watchtower:watchtower
EXPOSE 17842
ENTRYPOINT ["/usr/local/bin/watch-tower-api"]
