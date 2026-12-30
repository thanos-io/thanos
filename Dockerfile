# By default we pin to amd64 sha. Use make docker to automatically adjust for arm64 versions.
ARG BASE_DOCKER_SHA="d0da3f8069b7b9e662d6df34f6e6a93ae30a03310869c2c8650c0acda1867554"
FROM quay.io/prometheus/busybox@sha256:${BASE_DOCKER_SHA}
LABEL maintainer="The Thanos Authors"
LABEL org.opencontainers.image.source="https://github.com/thanos-io/thanos"
ARG BASE_DOCKER_SHA
LABEL org.opencontainers.image.base.name="quay.io/prometheus/busybox:latest"
LABEL org.opencontainers.image.base.digest="sha256:${BASE_DOCKER_SHA}"

RUN adduser \
    -D `#Dont assign a password` \
    -H `#Dont create home directory` \
    -u 1001 `#User id`\
    thanos

COPY --chown=thanos /thanos_tmp_for_docker /bin/thanos

USER 1001
ENTRYPOINT [ "/bin/thanos" ]
