FROM rust:1.100-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --package rust-indexer --package indexer-dashboard \
    && cp target/release/rust-indexer target/release/indexer-dashboard /usr/local/bin/

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /usr/local/bin/rust-indexer /usr/local/bin/indexer-dashboard /usr/local/bin/
ENTRYPOINT ["rust-indexer"]
CMD ["run", "--config", "/etc/indexer.yaml"]
