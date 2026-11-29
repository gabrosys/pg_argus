#!/bin/sh
# Builds the extension image of a CNPG operand image (design 11.2): FROM
# scratch with /lib/pg_argus.so and /share/extension, the library built
# against the operand's own PostgreSQL package version.
# Usage: oci.sh MAJOR OPERAND_IMAGE
# Output: image pg_argus:<version>-pg<major>, saved as
# $CARGO_TARGET_DIR/packages/pg_argus-<version>-pg<major>.tar.
# PG_ARGUS_TAG_SUFFIX, when set, is appended to the tag and to the tar name
# (pg_argus:<version>-pg<major><suffix>), so a parallel or experimental build
# does not retag the image other runs use. Unset, the names are as above.
set -eu
major=${1:?usage: oci.sh MAJOR OPERAND_IMAGE}
operand=${2:?usage: oci.sh MAJOR OPERAND_IMAGE}
here=$(cd "$(dirname "$0")" && pwd)
out=${CARGO_TARGET_DIR:?}/packages

pg_version=$(docker run --rm --entrypoint dpkg-query "$operand" -W -f '${Version}' "postgresql-$major")
"$here/deb.sh" "$major" "$pg_version"
tree=$out/stage/deb-$major/usr
version=$(sed -n "s/^default_version = '\\(.*\\)'$/\\1/p" \
    "$tree/share/postgresql/$major/extension/pg_argus.control")
stage=$out/stage/oci-$major
rm -rf "$stage"
mkdir -p "$stage/lib" "$stage/share/extension"
cp "$tree/lib/postgresql/$major/lib/pg_argus.so" "$stage/lib/"
cp "$tree/share/postgresql/$major/extension/"pg_argus* "$stage/share/extension/"
suffix=${PG_ARGUS_TAG_SUFFIX:-}
tag=pg_argus:$version-pg$major$suffix
docker build --quiet --target oci -t "$tag" -f "$here/Dockerfile" "$stage" >/dev/null
docker save -o "$out/pg_argus-$version-pg$major$suffix.tar" "$tag"
