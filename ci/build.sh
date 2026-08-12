#!/bin/sh
# breeze "build" stage command: builds the apiserver storage package (read-only
# reference), the storage-sql prototype, and the kube-apiserver-sqlite binary
# for the given commit in an isolated git worktree, never touching the shared
# working tree other agents may be editing.

# RESOURCE BUDGET (see ci/images.sh for the full reasoning). This box is shared with other
# agents; an unthrottled run here took it to load 72. nice/ionice cost nothing on an idle box
# and yield immediately on a busy one, and the explicit caps stop `go` from assuming the whole
# machine is ours. Override with CI_BUDGET.

# HARD CPU CAP, not advice. nice and GOMAXPROCS are both advisory — they change scheduling
# priority and Go's thread count, but nothing stops the compiler fan-out from touching every
# core, which is what took this shared box to load 72. So re-exec into a systemd scope with a
# real cgroup quota, the same mechanism breeze applies to the commands it runs.
#
# Inside the scope nproc reports the quota, so Go sizes GOMAXPROCS to it without being told.
# Override with CI_CPU_QUOTA (e.g. "400%" for four cores) or set CI_NO_SCOPE=1 to opt out.
ci_cores="$(nproc 2>/dev/null || echo 4)"
# PROBE FIRST, then exec. A failed `exec` takes the whole stage down with it, and this script
# is what breeze runs — so a scope that cannot be created here must degrade to "no extra cap"
# rather than to a failed build. breeze already applies its own quota to commands it runs, so
# that degradation is safe: the cap that matters when a HUMAN runs this by hand is the one this
# adds, and by-hand is exactly the case that took the box to load 72.
# ALREADY CAPPED? Ask the cgroup, not the environment. breeze wraps every command it runs in
# systemd-run --scope with a CPUQuota, so under breeze this script is already confined and
# nesting a second scope inside it FAILS — which is exactly how the first version of this
# change broke a build stage. cpu.max says "max" when unconfined and "<quota> <period>" when
# not, so this tests the property we actually care about rather than a name we might recognise.
ci_capped=0
ci_cg="/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup 2>/dev/null | head -1)"
if [ -r "$ci_cg/cpu.max" ]; then
	read -r ci_q _ < "$ci_cg/cpu.max" 2>/dev/null || ci_q="max"
	[ "$ci_q" = "max" ] || ci_capped=1
fi
if [ "$ci_capped" -eq 0 ] && [ -z "${CI_IN_SCOPE:-}" ] && [ -z "${CI_NO_SCOPE:-}" ] &&
	command -v systemd-run >/dev/null 2>&1; then
	ci_quota="${CI_CPU_QUOTA:-$(( (ci_cores / 4) * 100 ))%}"
	[ "${ci_quota%\%}" -ge 100 ] 2>/dev/null || ci_quota="100%"
	echo "$(basename "$0"): capping at CPUQuota=$ci_quota of $ci_cores cores (CI_CPU_QUOTA to change, CI_NO_SCOPE=1 to disable)"
	if systemd-run --user --scope -q --collect \
		-p CPUQuota="$ci_quota" -p CPUWeight="${CI_CPU_WEIGHT:-20}" \
		-- env CI_IN_SCOPE=1 "$0" "$@"; then
		exit 0
	fi
	# Not fatal: a build that runs uncapped beats a stage that fails for want of a cgroup.
	echo "$(basename "$0"): could not create a CPU scope; continuing uncapped" >&2
fi
cores="$(nproc 2>/dev/null || echo 4)"
# The cgroup already says how much CPU we may use (breeze's quota, or our own scope above), so
# spend that rather than a fraction of it — see ci/images.sh.
CI_BUDGET="${CI_BUDGET:-$cores}"
[ "$CI_BUDGET" -ge 2 ] || CI_BUDGET=2
export GOMAXPROCS="$CI_BUDGET"

# Deliberately NO `set -m`. Job control would put each background job in its own process group,
# and breeze times a stage out by killing the runner's GROUP — so job control does not help the
# tree die, it exempts the tree from the kill. Measured: after a timed-out images stage, five
# linkers survived twenty minutes with distinct PGIDs, none of them the runner's. Inheriting
# this script's group is what makes breeze's kill land.
trap 'kill 0 2>/dev/null' INT TERM HUP
set -u
REPO="$(cd "$(dirname "$0")/.." && pwd)"
commit="$1"
PKG="./staging/src/k8s.io/apiserver/pkg/storage/..."


# SCRATCH GOES ON REAL DISK, NOT tmpfs. /tmp here is tmpfs (23.4G, and already 15.3G used), so
# checking out a Kubernetes-scale worktree into it puts several GB in RAM — and tmpfs pages are
# charged to the CGROUP THAT WRITES THEM, so a stage doing this spends its own memory_high
# ceiling on its build output and then gets throttled for being over it. That is self-inflicted
# and invisible: nothing about "slow build" points at the scratch directory.
#
# The NVMe is the right home: 757 GB free and idle, while the repo and GOMODCACHE sit on a
# 5900-class spindle (coordinator's finding). Falls back to /tmp if it is not there.
# PREFER BREEZE'S OWN SCRATCH when we are running under it: the daemon creates it under the
# configured run_dir (the NVMe now) and SWEEPS it when the run resolves, including after a
# SIGKILL that our own trap cannot survive. Ours is the fallback for a by-hand run.
#
# It is USE-TESTED, not trusted. BREEZE_RUN_DIR spent its whole life pointing at a directory
# nothing created — exported correctly, unusable in fact — and every test around it checked
# that the variable was set rather than that the path could be written. So check writability
# and fall back; a variable naming a directory is not a directory.
CI_SCRATCH_DIR="${CI_SCRATCH_DIR:-}"
if [ -z "$CI_SCRATCH_DIR" ] && [ -n "${BREEZE_RUN_DIR:-}" ]; then
	ci_rd_fs=""
	if mkdir -p "$BREEZE_RUN_DIR" 2>/dev/null && [ -w "$BREEZE_RUN_DIR" ]; then
		ci_rd_fs="$(findmnt -no FSTYPE --target "$BREEZE_RUN_DIR" 2>/dev/null | head -1)"
		# NOT tmpfs, whatever anyone's config says. The reason this scratch moved at all is
		# that tmpfs pages are charged to the writing cgroup, so a worktree in RAM spends the
		# stage's own memory ceiling and then gets throttled for it. Today breeze's run_dir
		# points at the NVMe and this branch is a no-op — but that is someone else's config
		# being right, not an invariant, and the failure it prevents is invisible.
		if [ "$ci_rd_fs" = "tmpfs" ]; then
			echo "$(basename "$0"): BREEZE_RUN_DIR=$BREEZE_RUN_DIR is tmpfs; using disk scratch instead so the checkout is not charged to our memory ceiling" >&2
		else
			CI_SCRATCH_DIR="$BREEZE_RUN_DIR"
		fi
	else
		echo "$(basename "$0"): BREEZE_RUN_DIR=$BREEZE_RUN_DIR is not writable; using our own scratch" >&2
	fi
fi
if [ -z "$CI_SCRATCH_DIR" ]; then
	for cand in /mnt/nvme_data/ci-scratch /tmp; do
		if mkdir -p "$cand" 2>/dev/null && [ -w "$cand" ]; then CI_SCRATCH_DIR="$cand"; break; fi
	done
fi

wtdir="$(mktemp -d "$CI_SCRATCH_DIR/apsis-ci-build-XXXXXX")"
rm -rf "$wtdir"
cleanup() { git -C "$REPO" worktree remove --force "$wtdir" >/dev/null 2>&1; rm -rf "$wtdir"; }
trap cleanup EXIT

git -C "$REPO" worktree add --detach -q "$wtdir" "$commit" || exit 1
cd "$wtdir" || exit 1
# Plain workspace+vendor mode, no -mod flag. This used to need -mod=readonly
# to sidestep vendor/ entirely: the root go.mod required storage-sql (for
# cmd/kube-apiserver-sqlite below) plus ~50 other modules that
# vendor/modules.txt never listed, and Go's automatic vendor-consistency
# check fails for the WHOLE module when that happens — including unrelated
# reference packages like this one. `go work vendor` fixed the drift at the
# root, so the check now passes and the workaround is gone.
nice -n 10 go build "$PKG" && nice -n 10 go vet "$PKG" || exit 1

# storage-sql is its own Go module (no vendor/ dir of its own) and is NOT a
# member of the repo root's go.work, which lists the root module plus the 33
# staging/ ones. Go auto-discovers that go.work by walking up from cwd, so
# without GOWORK=off storage-sql gets swept into a workspace that doesn't
# list it and the build is refused.
cd "$wtdir/storage-sql" || exit 1
GOWORK=off go build ./... && GOWORK=off go vet ./... || exit 1

# cmd/kube-apiserver-sqlite lives in the root k8s.io/kubernetes module (it
# imports k8s.io/kubernetes/cmd/kube-apiserver/app, which only resolves
# correctly as part of the main module), so back out to the worktree root.
cd "$wtdir" || exit 1

# STORAGE-SQL IS A WORKSPACE MEMBER, SO IT IS NOT VENDORED — AND THIS GUARD CHECKS THAT IT
# STAYS THAT WAY. It used to be a local `replace` only, which made `go work vendor` copy
# sqlstore/pgstore/t4store/storecore into vendor/ as a SNAPSHOT: every build here reads the
# live tree via -mod=mod, so a stale copy could never fail anything in CI, while an ad-hoc
# `go build` at the repo root compiled the old snapshot and reported success. Adding
# ./storage-sql to go.work removed the copy rather than guarding it.
#
# The guard is kept because go.work says "generated file, do not edit" — hack/update-vendor.sh
# will drop that line if anyone runs it, silently restoring the snapshot. If vendor/ ever
# carries storage-sql again this fails on the first divergence instead of months later.
vendored="vendor/github.com/apsis-io/apsis/storage-sql"
if [ -d "$vendored" ]; then
	stale="$(find "$vendored" -type f -name '*.go' | while read -r f; do
		live="storage-sql/${f#"$vendored"/}"
		cmp -s "$f" "$live" || echo "  $live"
	done)"
	if [ -n "$stale" ]; then
		echo "$(basename "$0"): vendored storage-sql differs from the live tree:" >&2
		echo "$stale" >&2
		echo "  run 'go work vendor' at the repo root and commit vendor/" >&2
		exit 1
	fi
fi
# Stamp the same version info a real `make` build would via
# hack/lib/version.sh's ldflags (buildDate/gitCommit/gitVersion/...) — a
# plain `go build` leaves k8s.io/component-base/version at its unstamped
# placeholder ("v0.0.0-master+$Format:%H$"), which breaks anything that
# version-gates on the served Kubernetes version (observed breaking a Helm
# chart's kubeVersion check). hack/lib/*.sh are bash, not POSIX sh, hence
# the `bash -c` subshell from this `sh` script. KUBE_GIT_VERSION must be set
# explicitly: this repo is a shallow (--depth 1) clone, so version.sh's
# normal `git describe --tags` has no tags reachable and silently leaves
# gitVersion unstamped even with the ldflags wired up correctly.
#
# The suffix MUST use "+" (semver build metadata), never "-" (semver
# prerelease) — this was originally "-sqlstore" and broke the exact same
# class of Helm kubeVersion check this whole stamp exists to fix, just less
# obviously: semver constraint libraries (Masterminds/semver, what Helm
# uses) exclude prerelease versions from a plain floor check like
# ">=1.25.0" by design, so "v1.36.0-sqlstore" failed that check even though
# 1.36.0 > 1.25.0. Build metadata ("+sqlstore") is explicitly ignored for
# both precedence and constraint matching, so "v1.36.0+sqlstore" compares
# identically to "v1.36.0" — matching the convention real upstream
# Kubernetes itself uses for non-tagged builds (e.g.
# "v1.29.0-alpha.0.123+abcdef1234": "-alpha.0.123" is the real prerelease,
# "+abcdef1234" is just the build identifier). Real managed distros that
# instead suffix via "-" (EKS's "v1.29.4-eks-1234567", GKE's
# "v1.28.3-gke.100") hit this same class of chart-compatibility complaint
# for the same reason — don't copy that pattern.
#
# KUBE_GIT_TREE_STATE=clean is pinned for the same preset-wins reason: this
# worktree is freshly created, detached at exactly $commit, so the source IS
# clean by construction — but the storage build above mutates go.work.sum
# (workspace mode records missing sums even under -mod=readonly on commits
# whose committed go.work.sum lags the dep graph), which version.sh's
# `git status` otherwise misreads as a dirty tree and stamps an intermittent,
# misleading "+sqlstore-dirty".
KUBE_VERSION_TREE="$wtdir" . "$wtdir/ci/kube-version.sh" || exit 1
LDFLAGS="all=$(bash -c 'export KUBE_GIT_VERSION="'"$KUBE_BASE_VERSION"'+sqlstore" KUBE_GIT_TREE_STATE=clean; source hack/lib/init.sh >/dev/null 2>&1; kube::version::ldflags')" || exit 1
GOWORK=off go build -mod=mod -ldflags="$LDFLAGS" -o "$wtdir/kube-apiserver-sqlite" ./cmd/kube-apiserver-sqlite && GOWORK=off go vet -mod=mod ./cmd/kube-apiserver-sqlite || exit 1

# apoapsis bundles that same sqlstore-backed apiserver (reused as a library
# via cmd/kube-apiserver-sqlite/app, not duplicated) alongside unmodified
# kube-scheduler and kube-controller-manager as subcommands of one binary —
# same module, same LDFLAGS.
GOWORK=off go build -mod=mod -ldflags="$LDFLAGS" -o "$wtdir/apoapsis" ./cmd/apoapsis && GOWORK=off go vet -mod=mod ./cmd/apoapsis || exit 1

# Publish the binaries as build artifacts before the worktree (and the
# binaries with it) gets removed by the cleanup trap above. Kept under
# .git/breeze/, alongside breeze's own per-repo state — untracked,
# commit-keyed, and out of the way of the working tree other agents may be
# editing.
artifactdir="$REPO/.git/breeze/artifacts/$commit"
mkdir -p "$artifactdir" || exit 1
cp "$wtdir/kube-apiserver-sqlite" "$artifactdir/kube-apiserver-sqlite" || exit 1
"$artifactdir/kube-apiserver-sqlite" --version > "$artifactdir/VERSION" 2>&1
cp "$wtdir/apoapsis" "$artifactdir/apoapsis" || exit 1
"$artifactdir/apoapsis" apiserver --version > "$artifactdir/APOAPSIS_VERSION" 2>&1
echo "artifact: $artifactdir/kube-apiserver-sqlite"
echo "artifact: $artifactdir/apoapsis"
