#!/bin/sh
# The build job's tests (.github/workflows/ci.yml), the checks of
# `cargo test --locked --no-fail-fast <options>` in less time:
#
#   sh scripts/ci-test.sh [cargo options such as --workspace --features voice]
#
# One build of every test target, then one `cargo test` with the same options per target (the
# libraries' unit tests, the binaries', each integration test file, the doc tests). The unit tests
# run first and alone: some of them time a few hundred milliseconds and assume a quiet machine. The
# other targets then run a few at once, the integration test files with the most source first (a
# rough stand-in for the longest). Cargo builds nothing more for those runs and starts each test
# binary as a single `cargo test` does, with the same environment and working folder; a binary's
# own tests run in parallel as before. What changes is that binaries cargo would start one after
# another overlap: most of their time is spent waiting on the hubs, workers and fake servers they
# start. Many tests time those, so overlap costs reliability once the CPUs are busy: one target per
# CPU at most. The options must not select targets (`--test`, `--lib` and the like); each run adds
# its own.
#
# CATALY_TEST_JOBS sets how many targets run at once; the default is the CPU count. Every target
# runs even when another failed; the output is each target's log in turn, failing ones last and
# outside a collapsed group, and the exit status is 1 when any failed.
#
# Needs cargo and jq.
set -eu
export LC_ALL=C

# These three binaries account for about half the Apple Silicon test time. Cargo
# runs the selected binaries serially and fails if a named target disappears.
# The core shard keeps every other target, including newly added ones.
long_tests="lanes workers install"
case ${CATALY_TEST_SHARD:-} in
	long)
		for name in $long_tests; do set -- "$@" --test "$name"; done
		exec cargo test --locked --no-fail-fast "$@"
		;;
	core) ;;
	"") long_tests="" ;;
	*) echo "Unknown CATALY_TEST_SHARD: $CATALY_TEST_SHARD" >&2; exit 1 ;;
esac

jobs=${CATALY_TEST_JOBS:-$(getconf _NPROCESSORS_ONLN)}
work=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/ci-test.XXXXXX")
trap 'rm -rf "$work"' EXIT

cargo test --locked --no-run --message-format=json-render-diagnostics "$@" > "$work/build.json"
# One selector per line: `--lib` (every selected package's library) first, then `--test <name>`
# per integration test file by source size, largest first, then `--bins` (their binaries) and
# `--doc` when there is a library.
jq -r 'select(.reason == "compiler-artifact" and .profile.test) | .target
	| if .kind == ["bin"] then "bins"
	elif .kind == ["test"] then "test \(.name) \(.src_path)"
	else "lib" end' "$work/build.json" | awk '!seen[$0]++' > "$work/all"
{
	if grep -qx lib "$work/all"; then echo --lib; fi
	grep '^test ' "$work/all" | while read -r _ name src; do
		case " $long_tests " in *" $name "*) continue ;; esac
		echo "$(wc -c < "$src") $name"
	done | sort -rn | while read -r _ name; do echo "--test $name"; done | awk '!seen[$0]++'
	if grep -qx bins "$work/all"; then echo --bins; fi
	if grep -qx lib "$work/all"; then echo --doc; fi
} > "$work/targets"
echo "$(wc -l < "$work/targets" | tr -d ' ') test targets, $jobs at once after --lib: $(tr '\n' ' ' < "$work/targets")"

# One run: <n> (its line number) and its selector. It writes <n>.log and, when it fails, <n>.failed.
CATALY_CI_TEST_OPTIONS="$*"
CATALY_CI_TEST_WORK="$work"
export CATALY_CI_TEST_OPTIONS CATALY_CI_TEST_WORK
# shellcheck disable=SC2016 # the script expands its own variables when it runs
run='
	n=$1
	shift
	start=$(date +%s)
	# The options are plain words (see the header), split here on purpose.
	if cargo test --locked --no-fail-fast $CATALY_CI_TEST_OPTIONS "$@" > "$CATALY_CI_TEST_WORK/$n.log" 2>&1; then
		result=ok
	else
		result=FAILED
		: > "$CATALY_CI_TEST_WORK/$n.failed"
	fi
	echo "$result in $(($(date +%s) - start)) s: cargo test $*"
'
awk '{print NR, $0}' "$work/targets" > "$work/runs"
if [ "$(head -n 1 "$work/targets")" = --lib ]; then
	sh -c "$run" sh 1 --lib
	sed 1d "$work/runs" > "$work/rest"
	mv "$work/rest" "$work/runs"
fi
xargs -L 1 -P "$jobs" sh -c "$run" sh < "$work/runs"

failed=
n=0
while read -r target; do
	n=$((n + 1))
	if [ -e "$work/$n.failed" ]; then
		failed="$failed$n "
		continue
	fi
	echo "::group::cargo test $* $target"
	cat "$work/$n.log"
	echo "::endgroup::"
done < "$work/targets"
[ -z "$failed" ] && exit 0
for n in $failed; do
	target=$(sed -n "${n}p" "$work/targets")
	echo "::error::cargo test $* $target failed"
	cat "$work/$n.log"
done
exit 1
