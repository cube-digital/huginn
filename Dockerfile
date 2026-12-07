FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY . .
RUN cargo build --release --locked --bin huginn

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /src/target/release/huginn /huginn
EXPOSE 4318
# Explicit, so scanners see it: distroless :nonroot already defaults to this user (uid 65532).
USER nonroot:nonroot
ENTRYPOINT ["/huginn"]
