# syntax=docker/dockerfile:1
FROM rust:1.100.1-bookworm AS build
# RocksDB is C++, and its bindings are generated with libclang.
RUN apt-get update && apt-get install -y --no-install-recommends clang libclang-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
# The image already has the pinned toolchain, without rustfmt and clippy.
RUN rm rust-toolchain.toml
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p afs && cp target/release/afs /afs && mkdir /data

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /afs /afs
# A new volume takes over the owner of this directory.
COPY --from=build --chown=nonroot:nonroot /data /data
VOLUME /data
EXPOSE 9000
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s CMD ["/afs", "healthcheck"]
ENTRYPOINT ["/afs"]
