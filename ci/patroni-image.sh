#!/bin/sh
# breeze "patroni-image" stage command (and a standalone build): builds the apsis
# Patroni HA-Postgres image (storage-sql/patroni/) for the given commit in an isolated
# git worktree, verifies it actually runs Patroni + Postgres, and publishes it as an
# OCI-archive breeze artifact — the third image in the set (sqlite, pg, patroni).
#
# Unlike ci/images.sh this builds NO Go binary and carries no version ldflag: the image
# is postgres:18 + Patroni + the static config under storage-sql/patroni/, selected at
# deploy time by the static-pod manifests. Tagged <base>-patroni to sit alongside the
# -sqlstore / -pgstore images.
set -u
REPO="$(cd "$(dirname "$0")/.." && pwd)"
commit="$1"

wtdir="$(mktemp -d /tmp/breeze-ci-patroni-XXXXXX)"
rm -rf "$wtdir"
cleanup() { git -C "$REPO" worktree remove --force "$wtdir" >/dev/null 2>&1; rm -rf "$wtdir"; }
trap cleanup EXIT

git -C "$REPO" worktree add --detach -q "$wtdir" "$commit" || exit 1

KUBE_VERSION_TREE="$wtdir" . "$wtdir/ci/kube-version.sh" || exit 1
tag="kube-postgres-patroni:$KUBE_BASE_VERSION-patroni"
ctx="$wtdir/storage-sql/patroni"

podman build -t "$tag" -f "$ctx/Containerfile" "$ctx" || exit 1

# Verify the image actually has both Patroni and Postgres and they exec — the real
# regression this guards against is a broken pip install (missing pysyncobj / psycopg2)
# or a base without the PG binaries, which would only surface at deploy otherwise. Run
# the checks as a non-root user (postgres) since that's how the entrypoint runs Patroni.
pat="$(podman run --rm --entrypoint patroni "$tag" --version 2>&1)" || {
	echo "FAIL: patroni --version did not run: $pat" >&2; exit 1; }
case "$pat" in
*[Pp]atroni*) : ;;
*) echo "FAIL: unexpected patroni --version output: $pat" >&2; exit 1 ;;
esac

# pysyncobj is the Raft DCS backend — its absence is the most likely silent break, so
# assert it (and the driver) import.
podman run --rm --entrypoint python3 "$tag" -c 'import pysyncobj, psycopg2' \
	|| { echo "FAIL: pysyncobj/psycopg2 not importable in the image" >&2; exit 1; }

pg="$(podman run --rm --entrypoint /usr/lib/postgresql/18/bin/postgres "$tag" --version 2>&1)" || {
	echo "FAIL: postgres --version did not run: $pg" >&2; exit 1; }

artifactdir="$REPO/.git/breeze/artifacts/$commit/images"
mkdir -p "$artifactdir" || exit 1
podman save --format oci-archive -o "$artifactdir/kube-postgres-patroni-$KUBE_BASE_VERSION-patroni.oci.tar" \
	"localhost/$tag" || exit 1

echo "image ok: kube-postgres-patroni ($pat / $pg)"
echo "artifacts: $artifactdir/"
