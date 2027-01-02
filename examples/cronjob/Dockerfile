# In the folder of the repository, because the example takes the crate from there:
#     docker build -f examples/cronjob/Dockerfile -t settle .
# In a repository of your own build with `--locked`, so that the image has the versions that were tested.
FROM rust:1-slim-trixie AS build
# With little memory: --build-arg CARGO_BUILD_JOBS=2
ARG CARGO_BUILD_JOBS
WORKDIR /src
COPY . .
# What was built stays on this machine for the next time, and only the programs go on from here.
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/src/examples/target \
    cargo build --release -p settle --manifest-path examples/Cargo.toml && \
    cp examples/target/release/settle examples/target/release/service /

# Only to try it out: docker build --target service ..
FROM gcr.io/distroless/cc-debian13:nonroot AS service
COPY --from=build /service /service
ENTRYPOINT ["/service", "0.0.0.0:8080"]

# Nothing else is in here, not even a shell. In this form the program is the one that gets the signals.
FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /settle /settle
ENTRYPOINT ["/settle"]
