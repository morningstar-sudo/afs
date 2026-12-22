# syntax=docker/dockerfile:1
FROM rust:1.100.1-bookworm AS build
WORKDIR /src
COPY . .
# The image already has the pinned toolchain, without rustfmt and clippy.
RUN rm rust-toolchain.toml
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p afs && cp target/release/afs /afs

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /afs /afs
EXPOSE 9000
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s CMD ["/afs", "healthcheck"]
ENTRYPOINT ["/afs"]
