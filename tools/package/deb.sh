#!/bin/sh
# Builds pg-argus-<major>_<version>_<arch>.deb in a Debian trixie container,
# against the headers of PGDG's postgresql-server-dev-<major> (design 11.1).
# Usage: deb.sh MAJOR [PG_DEV_VERSION [DIR]]
#   PG_DEV_VERSION  the package version to build against; empty: the newest
#   DIR             where the deb goes, relative to $CARGO_TARGET_DIR/packages;
#                   default: that directory
# <arch> is the container's dpkg architecture (amd64, arm64). Next to the
# deb, pg-argus-<major>_<version>_<arch>.build records the build:
# pinned=PG_DEV_VERSION, built_against=the installed server-dev version,
# sha256=the hash of the deb. The installed tree stays in
# packages/stage/deb-<major> for oci.sh.
set -eu
usage='usage: deb.sh MAJOR [PG_DEV_VERSION [DIR]]'
major=${1:?$usage}
dev_version=${2:-}
dir=${3:-.}
here=$(cd "$(dirname "$0")" && pwd)
src=$(cd "$here/../.." && pwd)
out=${CARGO_TARGET_DIR:?}/packages
image=pg-argus-build-deb:$major

docker build --quiet --target deb --build-arg "PG_MAJOR=$major" \
    --build-arg "PG_DEV_VERSION=$dev_version" -t "$image" -f "$here/Dockerfile" "$here" >/dev/null
mkdir -p "$out/cargo" "$out/build/deb-$major" "$out/stage" "$out/$dir"
rm -rf "$out/stage/deb-$major"
# As the caller's user, so that the output can be deleted without root.
docker run --rm --user "$(id -u):$(id -g)" --memory 6g --cpus 4 \
    -e HOME=/tmp -e CARGO_HOME=/cargo -e CARGO_TARGET_DIR=/target -e CARGO_BUILD_JOBS=4 \
    -v "$src:/src:ro" -v "$out/cargo:/cargo" -v "$out/build/deb-$major:/target" -v "$out:/out" \
    -w /src "$image" sh -euc '
major=$1 dev_version=$2 debs=/out/$3
pg_config=/usr/lib/postgresql/$major/bin/pg_config
stage=/out/stage/deb-$major
# What `cargo pgrx init` writes, without the test cluster it also creates.
mkdir -p "$HOME/.pgrx"
printf "[configs]\npg%s = \"%s\"\n" "$major" "$pg_config" >"$HOME/.pgrx/config.toml"
cargo pgrx package -p pg_argus --pg-config "$pg_config" --no-default-features \
    --features "pg$major" --out-dir "$stage" --cargo=--locked
version=$(cargo pkgid --locked -p pg_argus | sed "s/.*[#@]//")
arch=$(dpkg --print-architecture)
root=/tmp/deb
cp -a "$stage" "$root"
# The libraries the .so needs (libc6, libgcc-s1 for unwinding), as a Debian
# build gives them; dpkg-shlibdeps reads debian/control in its directory.
mkdir -p /tmp/shlibs/debian
printf "Source: pg-argus\n\nPackage: pg-argus-%s\nArchitecture: %s\n" "$major" "$arch" \
    >/tmp/shlibs/debian/control
vars=$(cd /tmp/shlibs && dpkg-shlibdeps -O "-e$root/usr/lib/postgresql/$major/lib/pg_argus.so")
shlibs=$(printf "%s\n" "$vars" | sed -n "s/^shlibs:Depends=//p")
test -n "$shlibs"
mkdir "$root/DEBIAN"
cat >"$root/DEBIAN/control" <<CONTROL
Package: pg-argus-$major
Version: $version
Architecture: $arch
Maintainer: pg_argus <pg_argus@users.noreply.github.com>
Depends: $shlibs, postgresql-$major
Section: database
Priority: optional
Description: export PostgreSQL $major metrics and logs over OTLP
CONTROL
name=pg-argus-${major}_${version}_$arch
dpkg-deb --root-owner-group --build "$root" "$debs/$name.deb"
built_against=$(dpkg-query -W -f "\${Version}" "postgresql-server-dev-$major")
sha=$(sha256sum "$debs/$name.deb" | cut -d " " -f 1)
printf "pinned=%s\nbuilt_against=%s\nsha256=%s\n" "$dev_version" "$built_against" "$sha" \
    >"$debs/$name.build"
' sh "$major" "$dev_version" "$dir"
