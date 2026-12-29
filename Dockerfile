# The published image takes the binaries of the GitHub release, see
# .github/scripts/build-image.sh. `docker build .` compiles them from this checkout.

FROM rust:1.99-alpine AS build
RUN apk add --no-cache musl-dev
ARG TARGETARCH
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p matter-rs-server -p matter-rs-migrate \
 && install -D -t "/out/$TARGETARCH" target/release/matter-rs-server target/release/matter-rs-migrate

# One directory per architecture. `--build-context binaries=<dir>` puts the release
# binaries in its place, and then nothing is compiled.
FROM scratch AS binaries
COPY --from=build /out/ /

FROM --platform=$BUILDPLATFORM busybox:musl AS data
RUN install -d -m 700 -o 65532 -g 65532 /rootfs/data

FROM scratch
ARG TARGETARCH
COPY --from=data /rootfs/ /
COPY --from=binaries /$TARGETARCH/matter-rs-server /$TARGETARCH/matter-rs-migrate /usr/local/bin/
COPY LICENSE /
# A user without a name: the image has no /etc/passwd, and no shell either.
USER 65532:65532
ENV PATH=/usr/local/bin STORAGE_PATH=/data
VOLUME /data
EXPOSE 5580/tcp
HEALTHCHECK --start-period=20s CMD ["matter-rs-server", "--health-check"]
ENTRYPOINT ["matter-rs-server"]
