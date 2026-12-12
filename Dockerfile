# By default we pin to amd64 sha. Use make docker to automatically adjust for arm64 versions.
ARG BASE_DOCKER_SHA="d3412f772be30402dfdb73aa851df04685c3212a64145f4fc3efed8ed6b060e2"
FROM quay.io/prometheus/busybox@sha256:${BASE_DOCKER_SHA}
LABEL maintainer="The Thanos Authors"
LABEL org.opencontainers.image.source="https://github.com/thanos-io/thanos"

RUN adduser \
    -D `#Dont assign a password` \
    -H `#Dont create home directory` \
    -u 1001 `#User id`\
    thanos

COPY --chown=thanos /thanos_tmp_for_docker /bin/thanos

USER 1001
ENTRYPOINT [ "/bin/thanos" ]
