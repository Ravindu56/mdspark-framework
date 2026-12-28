# One image for the coordinator and the drivers (contract C5). Build it with docker/build.sh.
# Java 25.0.5
FROM eclipse-temurin:25-jre@sha256:daac5882d913911e9e6a8636545b89fa774963a97a2f18f57825d288246ff15a AS java

FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
# Debian 13 packages Open MPI 5.0.7.
# The base image is pinned. Package versions are not, because Debian's mirrors drop old ones.
# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install -y --no-install-recommends openmpi-bin openssh-server openssh-client \
    && rm -rf /var/lib/apt/lists/* /etc/ssh/ssh_host_* \
    && useradd --uid 1000 --create-home --shell /bin/bash --password '*' mdspark \
    && install -d -o mdspark -g mdspark /data/input /data/shared /data/results

COPY --from=java /opt/java/openjdk /opt/java
# Ranks start over SSH, where the image's environment does not apply. So java must be on the
# default path.
RUN ln -s /opt/java/bin/java /usr/local/bin/java

COPY docker/sshd_config docker/ssh_config /opt/mdspark/ssh/
COPY docker/entrypoint.sh /opt/mdspark/bin/entrypoint
COPY bin/mdspark-rank bin/jvm.options /opt/mdspark/bin/
COPY target/stage/lib /opt/mdspark/target/stage/lib

ARG REVISION
RUN test -n "$REVISION"
LABEL org.opencontainers.image.revision=$REVISION \
      org.opencontainers.image.source=https://github.com/Ravindu56/mdspark-framework \
      org.opencontainers.image.licenses=Apache-2.0
ENV MDSPARK_GIT_COMMIT=$REVISION \
    MPJ_SHARED_STORAGE=/data/shared \
    MDSPARK_IN_CONTAINER=1

USER mdspark
WORKDIR /home/mdspark
EXPOSE 2222
ENTRYPOINT ["/opt/mdspark/bin/entrypoint"]
CMD ["driver"]
