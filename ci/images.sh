#!/bin/sh
# breeze "images" stage command: builds kube-apiserver-sqlite (and its pgstore/t4store
# variants), apoapsis, kube-scheduler, and kube-controller-manager for the given commit in an
# isolated git worktree, packages each as a container image on the hardened
# chainguard/glibc-dynamic base -- pulled from docker.io, because cgr.dev has 403'd
# since 2026-08-13; it is the same image (see the base= line below). The hardened
# glibc base is required: these are dynamically
# linked, cgo/glibc binaries -- the stock registry.k8s.io/kube-* images are
# distroless-STATIC and won't exec them, see the commit history / saved
# memory for the "execvp: No such file or directory" failure this caused at
# the real cutover. The stage then verifies each image actually runs and
# reports the expected version, and publishes both the binaries and the images
# (as OCI archives) as breeze artifacts.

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
set -u
REPO="$(cd "$(dirname "$0")/.." && pwd)"
commit="$1"

# NOT "breeze-*": this directory is created by this script, whoever ran it. The old prefix
# claimed a provenance it could not confer, and it cost an hour — a runaway build here was
# reported as a breeze stage-timeout bug on the strength of its path alone, when no such stage
# had ever existed. A prefix is a name; breeze's own run dirs live under the daemon's state
# directory (.git/breeze/runs), which is a fact you can check.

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

wtdir="$(mktemp -d "$CI_SCRATCH_DIR/apsis-ci-images-XXXXXX")"
rm -rf "$wtdir"
cleanup() { git -C "$REPO" worktree remove --force "$wtdir" >/dev/null 2>&1; rm -rf "$wtdir"; }
trap cleanup EXIT

git -C "$REPO" worktree add --detach -q "$wtdir" "$commit" || exit 1
cd "$wtdir" || exit 1

# See build.sh for why KUBE_GIT_VERSION must be set explicitly (shallow
# --depth 1 clone, git describe --tags has no tags to find) and why the
# suffix is "+sqlstore" (semver build metadata), not "-sqlstore" (semver
# prerelease, which broke Helm kubeVersion floor checks like ">=1.25.0").
# The container image TAG below still has to stay "-sqlstore": "+" isn't a
# valid character in a Docker/OCI image tag. But the OCI archive FILENAMES
# can use "+", and do — a filename is not a semver-parsed tag, so there's no
# reason to misreport them as the prerelease "-sqlstore" the version isn't.
# KUBE_GIT_TREE_STATE=clean: the worktree is detached at exactly $commit, so
# the source is clean by construction; without the pin, build-generated files
# (go.work.sum updates — see build.sh) intermittently stamp "-dirty".
KUBE_VERSION_TREE="$wtdir" . "$wtdir/ci/kube-version.sh" || exit 1
LDFLAGS="all=$(bash -c 'export KUBE_GIT_VERSION="'"$KUBE_BASE_VERSION"'+sqlstore" KUBE_GIT_TREE_STATE=clean; source hack/lib/init.sh >/dev/null 2>&1; kube::version::ldflags')" || exit 1
# The Postgres-backend apiserver is the SAME cmd built with -tags pg; stamp it with a
# +pgstore build-metadata suffix (vs +sqlstore) so `kubectl version` on a pg-backed
# control plane reads Server Version: v<minor>.0+pgstore, telling it apart from a SQLite
# CP at a glance. Same +metadata (not -prerelease) reasoning as +sqlstore above.
LDFLAGS_PG="all=$(bash -c 'export KUBE_GIT_VERSION="'"$KUBE_BASE_VERSION"'+pgstore" KUBE_GIT_TREE_STATE=clean; source hack/lib/init.sh >/dev/null 2>&1; kube::version::ldflags')" || exit 1
# t4 image: the SAME cmd built with -tags t4, storing through t4store — t4's NATIVE KV API
# (not its etcd endpoint), so an embedded MVCC store with no loopback hop. Stamped +t4store
# so `kubectl version` names the backend, same as +sqlstore/+pgstore.
LDFLAGS_T4="all=$(bash -c 'export KUBE_GIT_VERSION="'"$KUBE_BASE_VERSION"'+t4store" KUBE_GIT_TREE_STATE=clean; source hack/lib/init.sh >/dev/null 2>&1; kube::version::ldflags')" || exit 1

imgdir="$wtdir/images"
mkdir -p "$imgdir" || exit 1

# ARCHITECTURES. amd64 is the fleet's norm; arm64 exists because engipi is aarch64 and could
# not run a single control-plane image we produced. Override with IMAGE_ARCHES to build one.
#
# The two are NOT verified the same way, deliberately. amd64 images are executed here and must
# report the expected version — that check exists to catch a base/binary mismatch, which shows
# up at DEPLOY time as an empty CrashLoop rather than at build time. arm64 images are checked
# statically only (ELF machine type, image config architecture): running them would need qemu
# emulation on every build, and the amd64 run already proves the source, the flags and the
# Containerfile. What that leaves unproven for arm64 is narrow but real — that the arm64 base
# image and the arm64 binary actually execute together — so if an arm64 image ever fails on a
# node with a loader or libc error, this is the check that would have caught it.
# DEFAULTS TO amd64 ALONE, deliberately. pipeline.hcl invokes this script by ABSOLUTE PATH in
# the main working tree, not from the stage's worktree — so whatever is edited here runs the
# next time anyone triggers an images stage, including work in progress. Building both arches
# by default turned an ordinary stage into a double build under load 72. arm64 is opt-in:
#
#   IMAGE_ARCHES="amd64 arm64" ci/images.sh <commit>
ARCHES="${IMAGE_ARCHES:-amd64}"

# Binaries are built CONCURRENTLY. There are nine of them now — four server binaries plus
# three apiserver storage variants that differ only by build tag, plus the CLIs — and each one
# ends in a single-threaded link of a ~170MB binary. Serially that grew past this stage's
# 10-minute budget and started timing out; the dependency compile is shared through the build
# cache, so the links are what actually parallelise. Each writes to its own output path.
# RESOURCE BUDGET. This box has other agents on it, and an unthrottled run here fans out a
# dozen builds each free to use every core — measured at load 72, which is not a build, it is a
# denial of service against everyone else's work. Two knobs, both overridable:
#
#   CI_JOBS       concurrent builds        (default: a quarter of the cores, min 2)
#   CI_GOMAXPROCS threads per build        (default: budget/CI_JOBS, min 1)
#
# Together they cap us near half the machine. nice/ionice do the rest: they cost us nothing
# when the box is idle and yield immediately when it is not, which is the behaviour you
# actually want from a background build.
# USE THE WHOLE ALLOWANCE, do not subdivide it again. nproc here reports what the cgroup
# permits — breeze's quota when breeze is running us, our own scope when it is not — so the
# budget question was already answered upstream and the only job left is spending it well.
#
# Stacking a second fraction on top is what made this stage time out: inside breeze's 14-core
# quota the old arithmetic produced 3 builds x 2 threads = 6 threads, less than half of what
# we had been granted, on a 10-minute budget that the unthrottled version used to fit in four.
# A cap that the supervisor already applied does not need applying twice.
cores="$(nproc 2>/dev/null || echo 4)"

# CONCURRENCY IS BOUNDED BY MEMORY, NOT BY CORES. One `go build` of a binary in this repo peaks
# at 6.4 GB across go/compile/link — measured by sampling RSS through a build — so cores are
# never the binding resource here: at cores/2 on a 14-core grant this asked for seven
# simultaneous builds, i.e. ~45 GB against a ceiling of 4. memory_high throttles instead of
# killing, so that did not fail, it just stopped making progress for 25 minutes.
#
# So read the ceiling and divide. memory.high is what our cgroup actually permits (breeze sets
# it per-pipeline); if it is unreadable or "max" we fall back to the core-based number, since
# an unconfined box is the case where memory was never the constraint.
ci_mem_per_build_gb=7
# breeze now EXPORTS the grant it applied (BREEZE_MEMORY_HIGH), which beats rediscovering it:
# reading our own cgroup works, but it made us reverse-engineer a number the thing that set it
# could simply tell us. Falls back to the cgroup for a by-hand run with no breeze around.
ci_mem_cg="/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup 2>/dev/null | head -1)"
ci_mem_jobs=""
# PREFER THE INTEGER breeze now exports. It added BREEZE_MEMORY_HIGH_BYTES after this script
# got the string form wrong ("16G" into $(( )) is a shell error), and it made a choice worth
# honouring: if the value is unparseable or infinite, the _BYTES variable is ABSENT rather than
# zero. So "string set, bytes missing" is breeze telling us it could not make sense of its own
# configuration — the one case where guessing is exactly wrong, since our own parser would then
# be inventing a number nobody validated.
ci_high=""
if [ -n "${BREEZE_MEMORY_HIGH_BYTES:-}" ]; then
	ci_high="$BREEZE_MEMORY_HIGH_BYTES"
elif [ -n "${BREEZE_MEMORY_HIGH:-}" ]; then
	echo "$(basename "$0"): BREEZE_MEMORY_HIGH=$BREEZE_MEMORY_HIGH but no _BYTES form — breeze could not parse its own ceiling, so neither will we; sizing from cores" >&2
fi
if [ -z "$ci_high" ] && [ -r "$ci_mem_cg/memory.high" ]; then
	ci_high="$(cat "$ci_mem_cg/memory.high" 2>/dev/null)"
fi

# DERIVE FROM WHATEVER ci_high ENDED UP BEING — deliberately outside the branch above, which is
# where this lived and why it never ran. The value can arrive from breeze's integer export OR
# from the cgroup file, and the parse was nested inside the cgroup branch: the moment the
# export existed, ci_high was set, the branch was skipped, and the derivation with it. The
# fallback then supplied the core-based number, silently, exactly as before.
#
# Two shapes: bytes ("17179869184") from either source, or a configured string ("16G") if a
# by-hand run reads a cgroup that has one. Normalise to GiB, then divide.
ci_gib=""
case "$ci_high" in
max | "") : ;;
*[!0-9]*)
	ci_num="${ci_high%[GgMmKk]*}"
	case "$ci_high" in
	*[Gg]*) ci_gib="$ci_num" ;;
	*[Mm]*) ci_gib=$(( ci_num / 1024 )) ;;
	*[Kk]*) ci_gib=$(( ci_num / 1048576 )) ;;
	esac
	;;
*) ci_gib=$(( ci_high / 1073741824 )) ;;
esac
if [ -n "$ci_gib" ] && [ "$ci_gib" -gt 0 ] 2>/dev/null; then
	ci_mem_jobs=$(( ci_gib / ci_mem_per_build_gb ))
fi

CI_JOBS="${CI_JOBS:-${ci_mem_jobs:-$((cores / 2))}}"
[ "$CI_JOBS" -ge 1 ] || CI_JOBS=1
[ "$CI_JOBS" -le "$cores" ] || CI_JOBS="$cores"
CI_GOMAXPROCS="${CI_GOMAXPROCS:-$((cores / CI_JOBS))}"
[ "$CI_GOMAXPROCS" -ge 1 ] || CI_GOMAXPROCS=1
echo "ci/images.sh: $CI_JOBS concurrent builds x $CI_GOMAXPROCS threads ($cores cores, ${ci_high:-unconfined} memory.high, ~${ci_mem_per_build_gb}G per build)"

# NO `set -m` HERE, and the reason is the opposite of what I first assumed. Job control gives
# each background build its OWN process group — which sounds like it helps a tree kill, and in
# fact defeats the one that matters: breeze times a stage out by killing the runner's process
# GROUP, so builds sitting in groups of their own simply do not receive it. Measured, after a
# 25-minute images stage was killed and five linkers kept running for another twenty minutes:
# each had a distinct PGID, none of them the runner's, all still inside the stage's cgroup.
#
# Without job control the builds inherit this script's group and breeze's kill reaches them.
# The trap below is then only for the signals we can actually catch; SIGKILL is not one, which
# is why the group membership is what does the real work.

pids=""
running=0
cleanup_builds() {
	for p in $pids; do
		kill -- "-$p" 2>/dev/null || kill "$p" 2>/dev/null
	done
}
# Covers the timeout case: breeze kills this script, and the trap takes the builds with it.
trap 'cleanup_builds' EXIT INT TERM HUP

build_bg() {
	# Block until a slot frees. FIFO rather than "any of them" because POSIX sh has no
	# wait -n; the oldest finishing first is close enough and costs nothing.
	if [ "$running" -ge "$CI_JOBS" ]; then
		oldest="${pids%% *}"
		[ -n "$oldest" ] && { wait "$oldest" || build_rc=1; }
		pids="${pids#* }"
		running=$((running - 1))
	fi
	( "$@" ) &
	pids="$pids $!"
	pids="${pids# }"
	running=$((running + 1))
}
build_rc=0
wait_builds() {
	for p in $pids; do
		wait "$p" || build_rc=1
	done
	pids=""
	running=0
	[ "$build_rc" -eq 0 ] || exit 1
}

# Every build is per-architecture now. CGO stays off: the default storage driver is pure Go
# (cgo only under -tags cgosqlite), which is what makes cross-compilation a plain GOARCH flag
# rather than a toolchain problem.
gobuild() { # gobuild <arch> <outfile> <ldflags> [extra go build args...]
	arch="$1"; out="$2"; ldf="$3"; shift 3
	build_bg nice -n 10 env GOWORK=off GOOS=linux GOARCH="$arch" CGO_ENABLED=0 \
		GOMAXPROCS="$CI_GOMAXPROCS" go build -mod=mod -p "$CI_GOMAXPROCS" -ldflags="$ldf" -o "$out" "$@"
}

for arch in $ARCHES; do
	mkdir -p "$imgdir/$arch" || exit 1
	gobuild "$arch" "$imgdir/$arch/kube-apiserver-sqlite" "$LDFLAGS" ./cmd/kube-apiserver-sqlite
	gobuild "$arch" "$imgdir/$arch/apoapsis" "$LDFLAGS" ./cmd/apoapsis
	gobuild "$arch" "$imgdir/$arch/kube-scheduler" "$LDFLAGS" ./cmd/kube-scheduler
	gobuild "$arch" "$imgdir/$arch/kube-controller-manager" "$LDFLAGS" ./cmd/kube-controller-manager
done

# pg image: the SAME kube-apiserver-sqlite cmd built with -tags pg, which swaps the
# storage backend from sqlstore (SQLite) to pgstore (Postgres). Same glibc base, but
# stamped +pgstore (LDFLAGS_PG) so its reported version distinguishes it from a SQLite
# CP; selected at runtime via --storage-pg-dsn. Keeping it a separate binary/image (not
# a flag on one image) keeps the default sqlite image free of the pgx dependency tree.
for arch in $ARCHES; do
	gobuild "$arch" "$imgdir/$arch/kube-apiserver-pgstore" "$LDFLAGS_PG" -tags pg ./cmd/kube-apiserver-sqlite
	gobuild "$arch" "$imgdir/$arch/kube-apiserver-t4store" "$LDFLAGS_T4" -tags t4 ./cmd/kube-apiserver-sqlite
done
# pgstore-migrate: the offline SQLite->Postgres migration CLI (separate storage-sql
# module, no version stamp needed) — a utility binary artifact, not a server image.
for arch in $ARCHES; do
	build_bg nice -n 10 sh -c 'cd storage-sql && GOWORK=off GOOS=linux GOARCH="$2" CGO_ENABLED=0 GOMAXPROCS='"$CI_GOMAXPROCS"' go build -p '"$CI_GOMAXPROCS"' -o "$1/pgstore-migrate" ./cmd/pgstore-migrate' _ "$imgdir/$arch" "$arch"
done
# t4store-migrate: the offline SQLite-or-Postgres -> t4 migration CLI. Same deal — a utility
# binary artifact, not a server image, but published so an operator runs the built-and-tested
# tool rather than one compiled by hand on the box.
for arch in $ARCHES; do
	build_bg nice -n 10 sh -c 'cd storage-sql && GOWORK=off GOOS=linux GOARCH="$2" CGO_ENABLED=0 GOMAXPROCS='"$CI_GOMAXPROCS"' go build -p '"$CI_GOMAXPROCS"' -o "$1/t4store-migrate" ./cmd/t4store-migrate' _ "$imgdir/$arch" "$arch"
done
# t4store-rollback: the reverse, t4 -> SQLite. Published for the same reason as the forward
# tool and one more: a rollback is run when something is already wrong, which is the worst
# moment to be building a binary from a working tree nobody has tested.
for arch in $ARCHES; do
	build_bg nice -n 10 sh -c 'cd storage-sql && GOWORK=off GOOS=linux GOARCH="$2" CGO_ENABLED=0 GOMAXPROCS='"$CI_GOMAXPROCS"' go build -p '"$CI_GOMAXPROCS"' -o "$1/t4store-rollback" ./cmd/t4store-rollback' _ "$imgdir/$arch" "$arch"
done
# storage-repair-bases: rebuilds per-key history destroyed by an older compaction, in EITHER
# backend. A recovery tool, so it ships as a tested artifact rather than a hand build.
for arch in $ARCHES; do
	build_bg nice -n 10 sh -c 'cd storage-sql && GOWORK=off GOOS=linux GOARCH="$2" CGO_ENABLED=0 GOMAXPROCS='"$CI_GOMAXPROCS"' go build -p '"$CI_GOMAXPROCS"' -o "$1/storage-repair-bases" ./cmd/storage-repair-bases' _ "$imgdir/$arch" "$arch"
done

# Everything above is in flight; nothing below may touch a binary until they finish.
wait_builds

artifactdir="$REPO/.git/breeze/artifacts/$commit"
mkdir -p "$artifactdir/images" || exit 1

build_image() {
	binname="$1"
	entrypoint="$2"
	# apoapsis is a multi-subcommand root with no Version field of its own
	# ("apoapsis --version" prints help, not a version) -- its version only
	# shows up on a real subcommand, e.g. "apoapsis apiserver --version".
	versionargs="${3:-}"
	# Build-metadata suffix: "+$meta" in the reported version (semver build metadata),
	# "-$meta" in the image tag ("+" isn't a legal OCI tag char). Defaults to sqlstore;
	# the Postgres apiserver passes "pgstore" so its version reads <base>+pgstore and
	# its tag <base>-pgstore.
	meta="${4:-sqlstore}"

	for arch in $ARCHES; do
		tag="$KUBE_BASE_VERSION-$meta"
		# amd64 keeps the UNSUFFIXED tag and filename it has always had. Peers ingest these
		# by exact name; renaming them to add "-amd64" would break tooling outside this repo
		# for no benefit. arm64 is additive.
		suffix=""
		if [ "$arch" != "amd64" ]; then
			tag="$tag-$arch"
			suffix="-$arch"
		fi
		d="$imgdir/$arch/$binname-ctx"
		mkdir -p "$d" || exit 1
		cp "$imgdir/$arch/$binname" "$d/$binname" || exit 1
		# SAME HARDENED BASE, REACHABLE REGISTRY. cgr.dev has returned 403 for
		# chainguard/glibc-dynamic since 2026-08-13, which blocked this stage outright —
		# and with it every roll, including the #20 fix. Chainguard mirrors the identical
		# image to Docker Hub, so pulling it from docker.io/chainguard restores the build
		# WITHOUT weakening anything: same glibc-dynamic base, same nonroot uid 65532, same
		# reason we need it (these are dynamically linked cgo/glibc binaries that the
		# distroless-STATIC registry.k8s.io images cannot exec).
		#
		# IMAGE_BASE still overrides, for a genuinely different base during diagnosis. An
		# override is logged loudly and produces a DIAGNOSTIC artifact — do not roll one to
		# a control plane as if it were the real thing. Either way the exec-the-binary check
		# below has to pass, which is what actually catches an incompatible base.
		base="${IMAGE_BASE:-docker.io/chainguard/glibc-dynamic:latest}"
		if [ -n "${IMAGE_BASE:-}" ]; then
			echo "images: *** DIAGNOSTIC BUILD: base overridden to $base (default is the chainguard glibc-dynamic base) ***"
		fi
		cat >"$d/Containerfile" <<EOF
FROM $base
COPY $binname $entrypoint
ENTRYPOINT ["$entrypoint"]
EOF
		# --platform pulls the base image's variant for this architecture rather than the
		# host's. Without it the arm64 binary would be layered onto an amd64 base, which is
		# exactly the mismatch the amd64 exec check exists to catch and which nothing would
		# catch here.
		podman build --platform "linux/$arch" -t "$binname:$tag" -f "$d/Containerfile" "$d" || exit 1

		if [ "$arch" = "amd64" ]; then
			# THE REAL CHECK, and it must actually exec the binary: a glibc/distroless base
			# mismatch is silent at build time and shows up at deploy time as
			# "execvp: No such file or directory" with an empty log.
			got="$(env -u HTTP_PROXY -u HTTPS_PROXY -u ALL_PROXY -u http_proxy -u https_proxy -u all_proxy \
				podman run --rm "localhost/$binname:$tag" $versionargs --version 2>&1)" || exit 1
			case "$got" in
			*"$KUBE_BASE_VERSION+$meta"*) : ;;
			*)
				echo "FAIL: $binname image reports unexpected version: $got" >&2
				exit 1
				;;
			esac
		else
			# STATIC CHECKS ONLY for cross-built arches — running them needs qemu on every
			# build, and the amd64 run above already proves the source, the flags and the
			# Containerfile. These catch the failures that are actually specific to
			# cross-building: the wrong binary in the image, or the host's base image.
			case "$(file -b "$imgdir/$arch/$binname")" in
			*"ARM aarch64"*) : ;;
			*)
				echo "FAIL: $binname for $arch is not an aarch64 binary: $(file -b "$imgdir/$arch/$binname")" >&2
				exit 1
				;;
			esac
			imgarch="$(podman image inspect --format '{{.Architecture}}' "localhost/$binname:$tag")" || exit 1
			if [ "$imgarch" != "$arch" ]; then
				echo "FAIL: $binname:$tag image architecture is $imgarch, want $arch (wrong base pulled)" >&2
				exit 1
			fi
			got="(not executed: cross-built $arch, verified statically)"
		fi

		cp "$imgdir/$arch/$binname" "$artifactdir/images/$binname$suffix" || exit 1
		podman save --format oci-archive -o "$artifactdir/images/$binname-$KUBE_BASE_VERSION+$meta$suffix.oci.tar" \
			"localhost/$binname:$tag" || exit 1
		echo "image ok: $binname ($arch) $got"
	done
}

build_image kube-apiserver-sqlite /usr/local/bin/kube-apiserver-sqlite
build_image apoapsis /usr/local/bin/apoapsis apiserver
build_image kube-scheduler /usr/local/bin/kube-scheduler
build_image kube-controller-manager /usr/local/bin/kube-controller-manager
build_image kube-apiserver-pgstore /usr/local/bin/kube-apiserver-pgstore "" pgstore
build_image kube-apiserver-t4store /usr/local/bin/kube-apiserver-t4store "" t4store

# Utility binaries (no image): published so a migration runs a tested artifact.
for arch in $ARCHES; do
	suffix=""
	[ "$arch" = "amd64" ] || suffix="-$arch"
	for util in pgstore-migrate t4store-migrate t4store-rollback storage-repair-bases; do
		cp "$imgdir/$arch/$util" "$artifactdir/images/$util$suffix" || exit 1
		echo "binary ok: $util ($arch)"
	done
done



echo "artifacts: $artifactdir/images/"
