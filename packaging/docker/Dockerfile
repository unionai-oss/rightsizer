# ghcr.io/unionai-oss/rsz: the image the Helm chart deploys (deploy/helm/rightsizer).
#
# Built by the release workflow from the same `rsz` binaries that ship in the
# GitHub release, the rightsizer-cli wheels, Homebrew and the .deb/.rpm. It does
# not compile anything: the build context holds `linux/amd64/rsz` and
# `linux/arm64/rsz`, and buildx picks one per platform.
#
#   docker buildx build --platform linux/amd64,linux/arm64 \
#     -f packaging/docker/Dockerfile <context with linux/{amd64,arm64}/rsz> -t …
#
# distroless/cc: glibc + CA certificates (rustls verifies against the system
# roots), no shell, uid 65532, matching the chart's securityContext.
FROM gcr.io/distroless/cc-debian12:nonroot
ARG TARGETPLATFORM
COPY --chmod=0755 ${TARGETPLATFORM}/rsz /usr/local/bin/rsz
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/rsz"]
