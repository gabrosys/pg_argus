# The image of lookup.sh: glibc's getent, strace to see how the lookup process
# is started, and Python for the name servers. The digest is that of the
# multi-architecture index of python:3.13-slim-trixie on Docker Hub, taken on
# 2026-11-25. strace is the version of trixie on that day: when Debian replaces
# it, the build fails and the version here is raised.
FROM python@sha256:7249d5587b78209a006dc4a3b5340678f84ea729239193aa559962cd8c1fce50
RUN apt-get update \
    && apt-get install --yes --no-install-recommends strace=6.13+ds-1 \
    && rm -rf /var/lib/apt/lists/*
COPY dns.py /usr/local/lib/dns.py
COPY server.py /usr/local/lib/server.py
