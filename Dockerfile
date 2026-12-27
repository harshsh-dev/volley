# Multi-stage build of the orchestrator, its relays and the demo clients (one image).
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --features volley-outbox/kafka \
      --bin volley-server --bin volley-relay --bin volley-kafka-bridge --bin demo-client --bin mongo-demo \
 && cp target/release/volley-server target/release/volley-relay target/release/volley-kafka-bridge \
      target/release/demo-client target/release/mongo-demo /usr/local/bin/

# Only the C library and certificates: no shell or packages to keep patched. Runs as non-root.
FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /usr/local/bin/volley-server /usr/local/bin/volley-relay /usr/local/bin/volley-kafka-bridge \
     /usr/local/bin/demo-client /usr/local/bin/mongo-demo /usr/local/bin/
EXPOSE 8080
CMD ["volley-server"]
