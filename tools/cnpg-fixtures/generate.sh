#!/usr/bin/env bash
# Writes the conformance fixtures with CNPG's own Go code. See README.md.
set -euo pipefail

usage() {
    echo "usage: $0 WORK_DIR [OUTPUT_DIR]" >&2
    exit 2
}

[[ $# -ge 1 && $# -le 2 && -n $1 ]] || usage

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
# shellcheck source=/dev/null
source "$here/commits.env"
# shellcheck source=/dev/null
source "$here/lib.sh"
go_environment

mkdir -p "$1"
work=$(cd "$1" && pwd -P)
output=${2:-$here/../../crates/argus-core/tests/fixtures}
mkdir -p "$output"
output=$(cd "$output" && pwd -P)

# Every file is written under a private name and renamed, so that nothing else
# in the two directories is touched and an interrupted run can be repeated.
private=()
cleanup() {
    [[ ${#private[@]} -eq 0 ]] || rm -rf -- "${private[@]}"
}
trap cleanup EXIT
tmp=$(mktemp -d "$work/.generate.XXXXXXXXXX")
private+=("$tmp")

cd "$work"
check_go

cnpg=$work/cnpg-$CNPG_COMMIT
suite=$work/yaml-test-suite-$YAML_SUITE_COMMIT
fetch "$cnpg" "$CNPG_URL" "$CNPG_COMMIT"
fetch "$suite" "$YAML_SUITE_URL" "$YAML_SUITE_COMMIT"

write_overlay "$tmp/overlay.json" "$cnpg"

mkdir "$tmp/out"
cd "$cnpg"
[[ -d $output/recorded ]] ||
    fail "$output/recorded is missing: the recorded result sets are committed, see record.sh"
go run -overlay "$tmp/overlay.json" ./cmd/pgargusfixture generate \
    -cnpg "$cnpg" -suite "$suite" -recorded "$output/recorded" -out "$tmp/out"
check_clean "$cnpg" "$CNPG_COMMIT"
check_clean "$suite" "$YAML_SUITE_COMMIT"

# The output directory holds the generated files and "recorded", which is not
# generated here. Anything else is left behind by a rename or does not belong.
unknown=()
shopt -s dotglob nullglob
for path in "$output"/*; do
    name=$(basename "$path")
    if [[ -L $path ]]; then
        unknown+=("$name")
    elif [[ $name == recorded ]]; then
        [[ -d $path ]] || unknown+=("$name")
    elif [[ ! -f $path || ! -f $tmp/out/$name ]]; then
        unknown+=("$name")
    fi
done
[[ ${#unknown[@]} -eq 0 ]] ||
    fail "$output has files that are not generated, remove them: ${unknown[*]}"

stage=$(mktemp -d "$output/.generate.XXXXXXXXXX")
private+=("$stage")
cp "$tmp/out"/*.json "$stage/"
for path in "$stage"/*.json; do
    mv -fT -- "$path" "$output/$(basename "$path")"
done
