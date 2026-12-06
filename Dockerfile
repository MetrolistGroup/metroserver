FROM rust:1.100.0-alpine AS builder

RUN apk add --no-cache musl-dev protobuf-dev

WORKDIR /build

COPY Cargo.toml Cargo.lock build.rs rust-toolchain.toml ./
COPY metroproto ./metroproto
COPY src ./src
RUN cargo build --release --locked

FROM alpine:3.24

RUN apk add --no-cache ca-certificates

RUN addgroup -g 1000 metrolist && \
    adduser -D -u 1000 -G metrolist metrolist

WORKDIR /app

COPY --from=builder /build/target/release/metroserver ./metroserver

RUN mkdir /app/data && chown metrolist:metrolist /app/data

USER metrolist

ENV DATABASE_FILE=/app/data/metroserver.db
VOLUME /app/data

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD wget --no-verbose --tries=1 --spider "http://localhost:${PORT:-8080}/health" || exit 1

CMD ["./metroserver"]
