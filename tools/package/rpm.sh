#!/bin/sh
# Builds pg_argus_<major>-<version>.<arch>.rpm (x86_64, aarch64) in a Rocky
# Linux 9 container, against the headers of PGDG's postgresql<major>-devel
# (design 11.1).
# Usage: rpm.sh MAJOR
# Output in $CARGO_TARGET_DIR/packages.
set -eu
major=${1:?usage: rpm.sh MAJOR}
here=$(cd "$(dirname "$0")" && pwd)
src=$(cd "$here/../.." && pwd)
out=${CARGO_TARGET_DIR:?}/packages
image=pg-argus-build-rpm:$major

docker build --quiet --target rpm --build-arg "PG_MAJOR=$major" \
    -t "$image" -f "$here/Dockerfile" "$here" >/dev/null
mkdir -p "$out/cargo" "$out/build/rpm-$major" "$out/stage"
rm -rf "$out/stage/rpm-$major"
# As the caller's user, so that the output can be deleted without root.
docker run --rm --user "$(id -u):$(id -g)" --memory 6g --cpus 4 \
    -e HOME=/tmp -e CARGO_HOME=/cargo -e CARGO_TARGET_DIR=/target -e CARGO_BUILD_JOBS=4 \
    -v "$src:/src:ro" -v "$out/cargo:/cargo" -v "$out/build/rpm-$major:/target" -v "$out:/out" \
    -w /src "$image" sh -euc '
major=$1
pg_config=/usr/pgsql-$major/bin/pg_config
stage=/out/stage/rpm-$major
# What `cargo pgrx init` writes, without the test cluster it also creates.
mkdir -p "$HOME/.pgrx"
printf "[configs]\npg%s = \"%s\"\n" "$major" "$pg_config" >"$HOME/.pgrx/config.toml"
cargo pgrx package -p pg_argus --pg-config "$pg_config" --no-default-features \
    --features "pg$major" --out-dir "$stage" --cargo=--locked
version=$(cargo pkgid --locked -p pg_argus | sed "s/.*[#@]//")
cat >/tmp/pg_argus.spec <<SPEC
%global debug_package %{nil}
%define _build_name_fmt %%{NAME}-%%{VERSION}.%%{ARCH}.rpm
Name: pg_argus_$major
Version: $version
Release: 1
Summary: export PostgreSQL $major metrics and logs over OTLP
License: Apache-2.0
Requires: postgresql$major-server

%description
pg_argus exports PostgreSQL $major metrics and logs over OTLP.

%install
cp -a $stage/. %{buildroot}/

%files
/usr/pgsql-$major/lib/pg_argus.so
/usr/pgsql-$major/share/extension/pg_argus*
SPEC
rpmbuild --quiet -bb --define "_topdir /tmp/rpm" --define "_rpmdir /out" /tmp/pg_argus.spec
' sh "$major"
