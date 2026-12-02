#!/bin/sh
# Derive the Kubernetes version this tree ACTUALLY IS, rather than asserting one.
#
# Sourced by build.sh, images.sh and patroni-image.sh from inside the checked-out
# worktree, so the answer describes the commit being built and not whatever the
# scripts were written against.
#
# WHY THIS EXISTS. Every one of those scripts used to hardcode "v1.36.0". The tree
# has said 1.37 since before this fork was cut, so every binary and image we have
# ever produced reported a version it was not — and the stamp is not cosmetic: it is
# what `kubectl version` serves, what Helm's kubeVersion constraints are matched
# against, and what a version-gated client uses to decide which APIs it may call.
# Worse, it disagreed with the binary's OWN behaviour: DefaultKubeBinaryVersion is a
# compile-time constant that the feature-gate machinery uses for emulation defaults,
# so the server behaved as 1.37 while announcing 1.36.
#
# WHY NOT `git describe`, which is upstream's own mechanism: it cannot work here.
# This checkout has no tags, and its root commit is PARENTLESS (a re-rooted copy of
# an upstream commit), so no tag is reachable from HEAD even if the tags were
# fetched. hack/lib/version.sh silently leaves gitVersion at its placeholder in that
# case, which is what the hardcode was working around — by replacing an unknown
# answer with a wrong one.
#
# WHY DefaultKubeBinaryVersion is the right source: upstream maintains it, bumps it
# every cycle, and the code itself reads it. Deriving from the value the BINARY
# believes means the announced version and the behaviour cannot drift apart, which
# is precisely the failure the hardcode produced.
#
# Sets KUBE_MINOR (1.37) and KUBE_BASE_VERSION (v1.37.0). Fails loudly rather than
# falling back to a literal: a wrong version that looks plausible is the thing this
# file exists to stop, so an underivable one must stop the build instead.

# THE CALLER PASSES THE TREE ROOT. No guessing from $0 or cwd, both of which lie
# here: pipeline.hcl invokes these scripts by ABSOLUTE path in the main repo, so $0
# points at the main tree while the build happens in a detached worktree, and
# patroni-image.sh never cds into that worktree at all. Either heuristic would read
# the version out of the wrong tree — usually the same commit, which is exactly what
# would make it silent.
: "${KUBE_VERSION_TREE:?ci/kube-version.sh: KUBE_VERSION_TREE must name the tree root being built}"
kube_version_source="$KUBE_VERSION_TREE/staging/src/k8s.io/component-base/version/base.go"

if [ ! -r "$kube_version_source" ]; then
	echo "ci/kube-version.sh: $kube_version_source is missing or unreadable (cwd $(pwd)) — cannot derive the Kubernetes version" >&2
	exit 1
fi

KUBE_MINOR="$(sed -n 's/.*DefaultKubeBinaryVersion[[:space:]]*=[[:space:]]*"\([0-9][0-9]*\.[0-9][0-9]*\)".*/\1/p' "$kube_version_source" | head -1)"
if [ -z "$KUBE_MINOR" ]; then
	echo "ci/kube-version.sh: no DefaultKubeBinaryVersion in $kube_version_source — upstream may have moved or renamed it; do NOT restore a hardcoded version, find the new source" >&2
	exit 1
fi

# Derive the exact patch version when available (preferring a reachable upstream
# v<minor>.<patch> git tag, then the top entry of CHANGELOG/CHANGELOG-<minor>.md
# so shallow --depth 1 CI checkouts still stamp the true patch release like
# v1.37.3 instead of v1.37.0), falling back to v<minor>.0.
KUBE_BASE_VERSION=""
if command -v git >/dev/null 2>&1; then
	KUBE_BASE_VERSION="$(git -C "$KUBE_VERSION_TREE" describe --tags --match "v${KUBE_MINOR}.[0-9]*" --exclude "*-*" --abbrev=0 2>/dev/null || true)"
fi
if [ -z "$KUBE_BASE_VERSION" ] && [ -r "$KUBE_VERSION_TREE/CHANGELOG/CHANGELOG-${KUBE_MINOR}.md" ]; then
	KUBE_BASE_VERSION="$(sed -n "s/^- \[\(v${KUBE_MINOR}\.[0-9][0-9]*\)\].*/\1/p" "$KUBE_VERSION_TREE/CHANGELOG/CHANGELOG-${KUBE_MINOR}.md" | head -1)"
fi
if [ -z "$KUBE_BASE_VERSION" ]; then
	KUBE_BASE_VERSION="v${KUBE_MINOR}.0"
fi

export KUBE_MINOR KUBE_BASE_VERSION
