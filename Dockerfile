FROM rust:1.100.1-alpine3.25 AS builder

RUN apk add --no-cache musl-dev protobuf-dev

WORKDIR /build

COPY Cargo.toml Cargo.lock build.rs ./
COPY metroproto ./metroproto
# Dependencies get their own layer, so a source change does not recompile them.
RUN mkdir src && echo 'fn main() {}' > src/main.rs && touch src/lib.rs && \
    cargo build --release --locked && \
    cargo clean --release --package metroserver && \
    rm -r src

COPY src ./src
RUN cargo build --release --locked

FROM alpine:3.25

RUN addgroup -g 1000 metrolist && \
    adduser -D -u 1000 -G metrolist metrolist && \
    install -d -o metrolist -g metrolist /app/data

WORKDIR /app

COPY --from=builder /build/target/release/metroserver ./

USER metrolist

ENV DATABASE_FILE=/app/data/metroserver.db
VOLUME /app/data

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD wget -q --spider "http://localhost:${PORT:-8080}/health" || exit 1

CMD ["./metroserver"]
