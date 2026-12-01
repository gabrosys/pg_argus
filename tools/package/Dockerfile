# Build images of the packages (design 11.1) and the extension image (11.2).
# The library is built against the headers of the PGDG packages it targets,
# never against the assertion-enabled servers of `cargo pgrx init`.
#   deb: Debian trixie with postgresql-server-dev-<major> from apt.postgresql.org
#   rpm: Rocky Linux 9 with postgresql<major>-devel from the PGDG yum repository
#   oci: FROM scratch, the layout of an image-volume extension
# The Rust layers come before PG_MAJOR so that both majors share them.

FROM debian:trixie-slim AS deb
RUN apt-get update \
    && apt-get install --yes --no-install-recommends \
       ca-certificates curl dpkg-dev gcc libc6-dev libclang-dev clang make pkg-config \
    && rm -rf /var/lib/apt/lists/*
ENV RUSTUP_HOME=/usr/local/rustup PATH=/usr/local/cargo/bin:$PATH \
    RUSTUP_TOOLCHAIN=1.99.1
RUN curl --proto '=https' --tlsv1.2 -fsSL https://sh.rustup.rs \
    | CARGO_HOME=/usr/local/cargo sh -s -- -y --no-modify-path --profile minimal --default-toolchain 1.99.1 \
    && CARGO_HOME=/usr/local/cargo cargo install --locked cargo-pgrx --version 0.20.1 \
    && rm -rf /usr/local/cargo/registry /usr/local/cargo/git
ARG PG_MAJOR
# Empty: the newest package; the extension image pins its PostgreSQL image's version,
# and the client package that the headers depend on with it.
ARG PG_DEV_VERSION=
RUN install -d /usr/share/postgresql-common/pgdg \
    && curl -fsSL --retry 3 --retry-all-errors https://www.postgresql.org/media/keys/ACCC4CF8.asc \
       -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc \
    && echo "deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt trixie-pgdg main" \
       > /etc/apt/sources.list.d/pgdg.list \
    && apt-get update \
    && apt-get install --yes --no-install-recommends libicu-dev \
       "postgresql-server-dev-${PG_MAJOR}${PG_DEV_VERSION:+=$PG_DEV_VERSION}" \
       ${PG_DEV_VERSION:+"postgresql-client-${PG_MAJOR}=$PG_DEV_VERSION"} \
    && rm -rf /var/lib/apt/lists/*

FROM rockylinux:9 AS rpm
RUN dnf install --assumeyes dnf-plugins-core \
    && dnf config-manager --set-enabled crb \
    && dnf install --assumeyes gcc make clang-devel rpm-build \
    && dnf clean all
ENV RUSTUP_HOME=/usr/local/rustup PATH=/usr/local/cargo/bin:$PATH \
    RUSTUP_TOOLCHAIN=1.99.1
RUN curl --proto '=https' --tlsv1.2 -fsSL https://sh.rustup.rs \
    | CARGO_HOME=/usr/local/cargo sh -s -- -y --no-modify-path --profile minimal --default-toolchain 1.99.1 \
    && CARGO_HOME=/usr/local/cargo cargo install --locked cargo-pgrx --version 0.20.1 \
    && rm -rf /usr/local/cargo/registry /usr/local/cargo/git
ARG PG_MAJOR
RUN dnf install --assumeyes \
       https://download.postgresql.org/pub/repos/yum/reporpms/EL-9-$(uname -m)/pgdg-redhat-repo-latest.noarch.rpm \
    && dnf --quiet --assumeyes module disable postgresql \
    && dnf install --assumeyes "postgresql${PG_MAJOR}-devel" \
    && dnf clean all

# Built with the staging directory of oci.sh as the context.
FROM scratch AS oci
COPY lib /lib
COPY share /share
