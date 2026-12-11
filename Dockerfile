# Build: docker build -t ferrite .
# Run:   docker run -p 6380:6380 ferrite --requirepass change-me
#
# Inside the container ferrite listens on all interfaces, so protected mode
# would refuse every client unless a password is set. Pass --requirepass, or
# --protected-mode no if the port is only reachable from a trusted network.

FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked --bin ferrite

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /src/target/release/ferrite /usr/local/bin/ferrite
EXPOSE 6380
USER nonroot
ENTRYPOINT ["/usr/local/bin/ferrite", "--bind", "0.0.0.0"]
