# raed in a container: built in one image (Rust toolchain), run in a small
# one (no compiler). Used by compose.yaml; on its own:
#
#   docker build -t raed .
#   docker run --rm -p 127.0.0.1:7878:7878 -e RAE_TOKEN=secret raed --listen 0.0.0.0:7878
FROM rust:1.100-slim-trixie AS build
WORKDIR /src
COPY . .
RUN cargo build --release --bin raed --bin hog

FROM debian:trixie-slim
# Jobs are processes started inside this container, so it needs the usual
# tools a job might call (sh, sleep, ...); trixie-slim has them.
RUN useradd --create-home --uid 10001 raed
COPY --from=build /src/target/release/raed /src/target/release/hog /usr/local/bin/
USER raed
WORKDIR /home/raed
EXPOSE 7878
ENTRYPOINT ["raed"]
