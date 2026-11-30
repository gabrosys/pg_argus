#!/bin/sh
# Builds pg-argus-<major>_<version>_amd64.deb in a Debian trixie container,
# against the headers of PGDG's postgresql-server-dev-<major> (design 11.1).
# Usage: deb.sh MAJOR [PG_DEV_VERSION]
#   PG_DEV_VERSION  the package version to build against; empty: the newest
# Output in $CARGO_TARGET_DIR/packages; the installed tree stays in
# packages/stage/deb-<major> for oci.sh.
set -eu
major=${1:?usage: deb.sh MAJOR [PG_DEV_VERSION]}
dev_version=${2:-}
here=$(cd "$(dirname "$0")" && pwd)
src=$(cd "$here/../.." && pwd)
out=${CARGO_TARGET_DIR:?}/packages
image=pg-argus-build-deb:$major

docker build --quiet --target deb --build-arg "PG_MAJOR=$major" \
    --build-arg "PG_DEV_VERSION=$dev_version" -t "$image" -f "$here/Dockerfile" "$here" >/dev/null
mkdir -p "$out/cargo" "$out/build/deb-$major" "$out/stage"
rm -rf "$out/stage/deb-$major"
# As the caller's user, so that the output can be deleted without root.
docker run --rm --user "$(id -u):$(id -g)" --memory 6g --cpus 4 \
    -e HOME=/tmp -e CARGO_HOME=/cargo -e CARGO_TARGET_DIR=/target -e CARGO_BUILD_JOBS=4 \
    -v "$src:/src:ro" -v "$out/cargo:/cargo" -v "$out/build/deb-$major:/target" -v "$out:/out" \
    -w /src "$image" sh -euc '
major=$1
pg_config=/usr/lib/postgresql/$major/bin/pg_config
stage=/out/stage/deb-$major
# What `cargo pgrx init` writes, without the test cluster it also creates.
mkdir -p "$HOME/.pgrx"
printf "[configs]\npg%s = \"%s\"\n" "$major" "$pg_config" >"$HOME/.pgrx/config.toml"
cargo pgrx package -p pg_argus --pg-config "$pg_config" --no-default-features \
    --features "pg$major" --out-dir "$stage" --cargo=--locked
version=$(cargo pkgid --locked -p pg_argus | sed "s/.*[#@]//")
root=/tmp/deb
cp -a "$stage" "$root"
mkdir "$root/DEBIAN"
cat >"$root/DEBIAN/control" <<CONTROL
Package: pg-argus-$major
Version: $version
Architecture: amd64
Maintainer: pg_argus <pg_argus@users.noreply.github.com>
Depends: postgresql-$major
Section: database
Priority: optional
Description: export PostgreSQL $major metrics and logs over OTLP
CONTROL
dpkg-deb --root-owner-group --build "$root" "/out/pg-argus-${major}_${version}_amd64.deb"
' sh "$major"
