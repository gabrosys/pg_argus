# The dev and stress container: PostgreSQL 18 and 19 built with assertions,
# the Rust toolchain and cargo-pgrx, strace, and passwordless sudo for the
# stress harness's resolv.conf fault. The digest is that of the
# multi-architecture index of ubuntu:24.04 on Docker Hub, taken on 2026-11-30.
FROM ubuntu@sha256:562111b88caa79c71391c0c4d3c2114a7d5c35915c20561fd893cb1e07929e6b
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends \
    bison flex libclang-18-dev clang-18 libicu-dev liburing-dev libreadline-dev pkg-config \
    strace zlib1g-dev build-essential curl ca-certificates git bzip2 sudo python3 procps iproute2 \
    && rm -rf /var/lib/apt/lists/*
RUN useradd -m -u 502 -s /bin/bash dev && echo 'dev ALL=(ALL) NOPASSWD:ALL' >/etc/sudoers.d/dev
USER dev
ENV HOME=/home/dev PATH=/home/dev/.cargo/bin:/home/dev/.local/postgres/bin:$PATH
RUN curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain 1.99.1 -c clippy -c rustfmt
RUN cargo install --locked --version 0.20.1 cargo-pgrx
COPY --chown=dev build-pg.sh /home/dev/build-pg.sh
RUN bash /home/dev/build-pg.sh 18.7 441dfae4280cae3e0425e5f876f80559fb0731c140f1aae22b3e5a54d0411bfd
RUN bash /home/dev/build-pg.sh 19.0 a89fd70efbad6a08c7dbed8d4872e3af30170d9e5ca9dc7906523be95b4e692d --with-liburing
RUN printf '[configs]\npg18 = "/home/dev/.local/postgres/18/bin/pg_config"\npg19 = "/home/dev/.local/postgres/19/bin/pg_config"\n' > /home/dev/.pgrx/config.toml 2>/dev/null || (mkdir -p /home/dev/.pgrx && printf '[configs]\npg18 = "/home/dev/.local/postgres/18/bin/pg_config"\npg19 = "/home/dev/.local/postgres/19/bin/pg_config"\n' > /home/dev/.pgrx/config.toml)
