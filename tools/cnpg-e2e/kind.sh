#!/usr/bin/env bash
# A kind cluster with the CNPG operator for the CNPG tests.
# Usage: kind.sh create NAME | load NAME IMAGE... | delete NAME
# CNPG_REPO names a cloudnative-pg checkout, which create reads the manifest from.
# Local images go into the node's containerd (`pullPolicy: Never`); registry images
# (operator, operands) are pulled by the node.
set -euo pipefail

export PATH=$HOME/.local/bin:$PATH
node_image=kindest/node:v1.37.0
cnpg_commit=1a61c1ac
cnpg_manifest=releases/cnpg-1.31.0-rc1.yaml

usage() {
    echo "usage: $0 create NAME | load NAME IMAGE... | delete NAME" >&2
    exit 2
}

# `kind load docker-image` first; the archive route when the docker image store
# hands kind an image it cannot import.
# The archive directory of load, global so that the EXIT trap still sees it
# after the function has returned.
tmp=
trap '[[ -z $tmp ]] || rm -rf "$tmp"' EXIT
load() {
    local name=$1 image
    shift
    for image in "$@"; do
        docker image inspect "$image" >/dev/null 2>&1 || docker pull --quiet "$image" >/dev/null
        if kind load docker-image --name "$name" "$image" >/dev/null 2>&1; then
            echo "loaded $image with kind load docker-image" >&2
        else
            tmp=$(mktemp -d "${TMPDIR:-/tmp}/kind-load.XXXXXXXXXX")
            docker save --platform linux/amd64 -o "$tmp/image.tar" "$image"
            kind load image-archive --name "$name" "$tmp/image.tar" >/dev/null
            echo "loaded $image with kind load image-archive" >&2
            rm -rf "$tmp"
            tmp=
        fi
    done
}

[[ $# -ge 2 ]] || usage
command=$1 name=$2
shift 2
case $command in
create)
    cnpg_repo=${CNPG_REPO:?CNPG_REPO must name a cloudnative-pg checkout}
    git -C "$cnpg_repo" cat-file -e "$cnpg_commit^{commit}" 2>/dev/null ||
        { echo "kind.sh: commit $cnpg_commit is not in $cnpg_repo; fetch it there first" >&2; exit 1; }
    git -C "$cnpg_repo" cat-file -e "$cnpg_commit:$cnpg_manifest" 2>/dev/null ||
        { echo "kind.sh: $cnpg_manifest is not in commit $cnpg_commit of $cnpg_repo" >&2; exit 1; }
    kind create cluster --name "$name" --image "$node_image" --wait 120s >&2
    # A fresh control plane can answer "etcdserver: request timed out"; apply is idempotent.
    for attempt in 1 2 3; do
        git -C "$cnpg_repo" show "$cnpg_commit:$cnpg_manifest" |
            kubectl --context "kind-$name" apply --server-side -f - >/dev/null && break
        [[ $attempt -lt 3 ]] || exit 1
        sleep 10
    done
    kubectl --context "kind-$name" -n cnpg-system rollout status deployment/cnpg-controller-manager --timeout=180s >&2
    ;;
load)
    [[ $# -ge 1 ]] || usage
    load "$name" "$@"
    ;;
delete)
    # Right after a failed step docker can refuse to kill the node; a stop first helps.
    kind delete cluster --name "$name" >&2 || {
        docker stop -t 5 "$name-control-plane" >/dev/null 2>&1 || true
        kind delete cluster --name "$name" >&2
    }
    ;;
*)
    usage
    ;;
esac
