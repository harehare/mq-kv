# Build:  docker build -t mq-kv .
# Run:    docker run -d -p 127.0.0.1:6380:6380 -e MQKV_PASSWORD=... -v mq-kv:/data mq-kv

FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN useradd --system --user-group mq-kv && install -d -o mq-kv -g mq-kv /data
COPY --from=build /src/target/release/mq-kv /usr/local/bin/mq-kv
USER mq-kv
VOLUME /data
WORKDIR /data
EXPOSE 6380
# As PID 1 it stops on SIGTERM, which `docker stop` sends.
ENTRYPOINT ["mq-kv"]
# Listens on every interface of the container. Without MQKV_PASSWORD, protected mode
# refuses what comes from outside it.
CMD ["--aof", "/data/data.aof", "0.0.0.0:6380"]
