# Both images are multi-platform; the digests are those of the index.
FROM rust:1.100.1-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d AS build
# Embeds the list of dependencies, so that scanners can find them in the binary.
RUN cargo install --locked cargo-auditable@0.7.8
WORKDIR /src
COPY . .
ENV CARGO_PROFILE_RELEASE_STRIP=symbols
RUN cargo auditable build --release --locked

# For the archives of a release: docker build --target binary --output .
FROM scratch AS binary
COPY --from=build /src/target/release/relaybox /

# glibc, libstdc++ and CA certificates; no shell.
FROM gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f
COPY --from=build /src/target/release/relaybox /relaybox
# By number, so that Kubernetes can check runAsNonRoot.
USER 65532:65532
# Loopback only. Without it there is nothing to ask about the health of the worker.
ENV METRICS_ADDR=127.0.0.1:9090
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s CMD ["/relaybox", "healthcheck"]
ENTRYPOINT ["/relaybox"]
