#!/bin/sh
# Builds the extension image for a PostgreSQL image (design 11.2): FROM
# scratch with /lib/pg_argus.so and /share/extension, the library built
# against that image's own PostgreSQL package version.
# Usage: oci.sh MAJOR OPERAND_IMAGE
# Output: image pg_argus:<version>-pg<major>, saved as
# $CARGO_TARGET_DIR/packages/pg_argus-<version>-pg<major>.tar; the deb built on
# the way and its record stay in packages/stage/oci-deb-<major>.
# PG_ARGUS_TAG_SUFFIX, when set, is appended to the tag and to the tar name
# (pg_argus:<version>-pg<major><suffix>), so a parallel or experimental build
# does not retag the image other runs use. Unset, the names are as above.
set -eu
major=${1:?usage: oci.sh MAJOR OPERAND_IMAGE}
operand=${2:?usage: oci.sh MAJOR OPERAND_IMAGE}
here=$(cd "$(dirname "$0")" && pwd)
out=${CARGO_TARGET_DIR:?}/packages

pg_version=$(docker run --rm --entrypoint dpkg-query "$operand" -W -f '${Version}' "postgresql-$major")
# Its deb goes to its own directory, so that the deb of deb.sh, built against
# the newest version, stays in packages.
"$here/deb.sh" "$major" "$pg_version" "stage/oci-deb-$major"
tree=$out/stage/deb-$major/usr
# The release version of the workspace, as in the names of the deb and the
# rpm, read without a toolchain on the host; the SQL version of
# pg_argus.control is another.
manifest=$here/../../Cargo.toml
test "$(grep -c '^version = "' "$manifest")" = 1
version=$(sed -n 's/^version = "\([^"]*\)".*/\1/p' "$manifest")
test -n "$version"
stage=$out/stage/oci-$major
rm -rf "$stage"
mkdir -p "$stage/lib" "$stage/share/extension"
cp "$tree/lib/postgresql/$major/lib/pg_argus.so" "$stage/lib/"
cp "$tree/share/postgresql/$major/extension/"pg_argus* "$stage/share/extension/"
suffix=${PG_ARGUS_TAG_SUFFIX:-}
tag=pg_argus:$version-pg$major$suffix
docker build --quiet --target oci -t "$tag" -f "$here/Dockerfile" "$stage" >/dev/null
docker save -o "$out/pg_argus-$version-pg$major$suffix.tar" "$tag"
