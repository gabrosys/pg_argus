#!/usr/bin/env bash
set -euo pipefail
version=$1 sha=$2; shift 2
dir=$(mktemp -d)
curl --fail -sS -L --retry 3 -o "$dir/pg.tar.bz2" "https://ftp.postgresql.org/pub/source/v$version/postgresql-$version.tar.bz2"
echo "$sha  $dir/pg.tar.bz2" | sha256sum --check --strict -
tar -xjf "$dir/pg.tar.bz2" -C "$dir"
cd "$dir/postgresql-$version"
CPPFLAGS='-DUSE_ASSERT_CHECKING=1 -DRANDOMIZE_ALLOCATED_MEMORY=1' ./configure --quiet \
  --prefix="$HOME/.local/postgres/${version%%.*}" --enable-debug --enable-cassert "$@"
make --silent -j4
make --silent install
make --silent -C contrib/test_decoding install
rm -rf "$dir"
