# syntax=docker/dockerfile:1
# Built from the repository root:
#   docker build -f docker/Dockerfile -t lightkeel .                    the server image (published)
#   docker build -f docker/Dockerfile --target demo -t lightkeel:dev .  plus the demo clients (compose stacks)
# Or `make image` and `make image-dev`.

FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --features lightkeel-outbox/kafka \
      --bin lightkeel-server --bin lightkeel-relay --bin lightkeel-kafka-bridge \
 && mkdir -p /out \
 && cp target/release/lightkeel-server target/release/lightkeel-relay target/release/lightkeel-kafka-bridge /out/

FROM build AS build-demo
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --features lightkeel-outbox/kafka --bin demo-client --bin mongo-demo \
 && cp target/release/demo-client target/release/mongo-demo /out/

# Only the C library and certificates: no shell or packages to keep patched. Runs as non-root.
FROM gcr.io/distroless/cc-debian13:nonroot AS demo
COPY --from=build-demo /out/ /usr/local/bin/
EXPOSE 8080
CMD ["lightkeel-server"]

# The default target, and the image that is published: the server, the outbox relay and the Kafka bridge.
FROM gcr.io/distroless/cc-debian13:nonroot AS server
COPY --from=build /out/ /usr/local/bin/
EXPOSE 8080
CMD ["lightkeel-server"]
