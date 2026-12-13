#!/bin/sh
# Follows stock OMP releases (DESIGN 3.4 and 10.5). `.github/workflows/omp-follow.yml` runs it after
# each nightly or manually dispatched ci run on main:
#
#   sh scripts/omp-follow.sh [--dry-run] decide <run-id>
#   sh scripts/omp-follow.sh [--dry-run] bump <version> <body-file>
#   sh scripts/omp-follow.sh [--dry-run] report <version> <body-file>
#
# decide reads the run's jobs and logs and prints, in GITHUB_OUTPUT form, `action` (none, bump or
# report), `version` (the OMP release its `contract against latest OMP` jobs ran, which the
# `targets` job resolves once per run) and `body` (the pull request or issue text). A release
# newer than TESTED in src/omp/mod.rs, the one place that names the tested version, gives bump
# when every target passed and report when any target failed. Anything else gives none: a release
# at or below TESTED, a run that is not a nightly or dispatch on main, a run where some target
# did not finish or did not run.
#
# bump raises TESTED to <version> on the branch omp/tested and opens its pull request, or updates
# the open one; a pull request for that version closed without merging is left alone. An open
# issue for that version is closed by the pull request when it merges.
# report opens the issue "OMP v<version> breaks the contract suite", or updates the open one.
#
# --dry-run changes nothing: it prints the file change, the text and every git and gh command
# that would change something.
#
# Needs gh (authenticated through GH_TOKEN), git, jq and GITHUB_REPOSITORY=<owner>/<name>.
set -eu
export LC_ALL=C

fail() {
	echo "omp-follow: $*" >&2
	exit 1
}

note() {
	echo "omp-follow: $*" >&2
}

usage="usage: sh scripts/omp-follow.sh [--dry-run] decide <run-id> | bump <version> <body-file> | report <version> <body-file>"
dry=false
if [ "${1-}" = --dry-run ]; then
	dry=true
	shift
fi
[ $# -ge 2 ] || fail "$usage"
repo=${GITHUB_REPOSITORY-}
[ -n "$repo" ] || fail "GITHUB_REPOSITORY is not set"
root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

targets="linux-x64 linux-arm64 darwin-arm64 darwin-x64 windows-x64"
constant='^pub(crate) const TESTED: Version = Version(\([0-9]*\), \([0-9]*\), \([0-9]*\));$'
tested=$(sed -n "s/$constant/\1.\2.\3/p" "$root/src/omp/mod.rs")
[ -n "$tested" ] || fail "src/omp/mod.rs holds no TESTED constant"

# Whether release $1 is above release $2 (both X.Y.Z).
above() {
	echo "$1 $2" | awk '{
		split($1, a, "."); split($2, b, ".")
		for (i = 1; i <= 3; i++) if (a[i] + 0 != b[i] + 0) exit !(a[i] + 0 > b[i] + 0)
		exit 1
	}'
}

# Runs a command that changes something, or with --dry-run prints it.
act() {
	if $dry; then
		printf 'dry-run:'
		printf " '%s'" "$@"
		echo
	else
		"$@"
	fi
}

# Prints text file $2 under the heading $1 with --dry-run.
show() {
	if $dry; then
		echo "--- $1"
		cat "$2"
		echo "---"
	fi
}

check_args() {
	echo "$1" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+$' || fail "not a release number: $1"
	[ -f "$2" ] || fail "no body file $2"
}

# Prints action=none and ends: nothing to do for this run.
none() {
	note "$*"
	echo "action=none"
	exit 0
}

# The number of the open issue for release $1, if any.
open_issue() {
	gh api --paginate "repos/$repo/issues?state=open&per_page=100" > "$tmp/issues.json"
	jq -rs --arg t "OMP v$1 breaks the contract suite" \
		'add // [] | map(select(.pull_request == null and .title == $t))[0].number // empty' "$tmp/issues.json"
}

# Field $2 of the job named $1 in jobs.json, or "missing".
job() {
	jq -r --arg n "$1" "map(select(.name == \$n))[0].$2 // \"missing\"" "$tmp/jobs.json"
}

# Runner command echoes contain ANSI colour codes. Newer gh rejects them even
# when redirected. Accept them only into a private file, never the job output.
job_log() {
	gh api ${log_flag:+"$log_flag"} "repos/$repo/actions/jobs/$1/logs" > "$tmp/raw.log"
	esc=$(printf '\033')
	sed "s/$esc\\[[0-9;]*m//g; s/^[^ ]*[0-9]T[0-9:.]*Z //" "$tmp/raw.log" |
		tr -d '\000-\010\013-\037\177' > "$tmp/job.log"
}

# The section of failed target $1 in the issue body.
failed_section() {
	name="contract against latest OMP ($1)"
	job_log "$(job "$name" id)"
	steps=$(jq -r --arg n "$name" \
		'map(select(.name == $n))[0] | [.steps[]? | select(.conclusion == "failure") | .name] | join(", ")' \
		"$tmp/jobs.json")
	# The names in the last `failures:` list before each failed test result, with the test binary.
	awk '
		$1 == "Running" {
			path = $2
			gsub(/\\/, "/", path)
			if (path ~ /^tests\//) { b = path; sub(/^tests\//, "", b); sub(/\.rs$/, "", b) }
		}
		/^failures:$/ { n = 0; next }
		/^    [^ ]+$/ { names[++n] = substr($0, 5); next }
		/^test result: FAILED/ { for (i = 1; i <= n; i++) print b "::" names[i] }
		/^test result: / { n = 0 }
	' "$tmp/job.log" | sort -u | head -n 30 | cut -c 1-200 > "$tmp/tests.txt"
	# Each panic with the lines that follow it, up to the next test line, and the error lines.
	awk '
		/ panicked at / { k = 10 }
		k > 0 && /^test .* \.\.\. / { k = 0 }
		k > 0 { print; k--; next }
		/^##\[error\]/ || /^error: / { print }
	' "$tmp/job.log" > "$tmp/excerpt.txt"
	[ -s "$tmp/excerpt.txt" ] || tail -n 30 "$tmp/job.log" > "$tmp/excerpt.txt"
	echo
	echo "### $1"
	echo
	echo "[Job log]($(job "$name" html_url)). Failed steps: ${steps:-none reported}."
	echo
	if [ -s "$tmp/tests.txt" ]; then
		echo "Failing tests:"
		echo
		sed "s/.*/- \`&\`/" "$tmp/tests.txt"
	else
		echo "The log names no failing test."
	fi
	echo
	echo '````text'
	head -n 30 "$tmp/excerpt.txt" | cut -c 1-300 | sed "s/\`\`\`\`/\` \` \` \`/g"
	echo '````'
}

decide() {
	run=$1
	gh api "repos/$repo/actions/runs/$run" > "$tmp/run.json"
	event=$(jq -r .event "$tmp/run.json")
	url=$(jq -r .html_url "$tmp/run.json")
	sha=$(jq -r '.head_sha[0:12]' "$tmp/run.json")
	case $event in
	schedule) kind=nightly ;;
	workflow_dispatch) kind="manually dispatched" ;;
	*) none "run $run is a $event run; only nightly and dispatched runs on main count" ;;
	esac
	if [ "$(jq -r .head_branch "$tmp/run.json")" != main ] ||
		[ "$(jq -r .head_repository.full_name "$tmp/run.json")" != "$repo" ]; then
		none "run $run is not on $repo main"
	fi
	gh api --paginate "repos/$repo/actions/runs/$run/jobs?per_page=100" > "$tmp/pages.json"
	jq -s '[.[].jobs[]]' "$tmp/pages.json" > "$tmp/jobs.json"
	id=$(job targets id)
	[ "$id" != missing ] || none "run $run has no targets job"
	log_flag=
	if gh api --help | grep -q -- '--allow-escape-sequences'; then
		log_flag=--allow-escape-sequences
	fi
	job_log "$id"
	tag=$(sed -n 's/^OMP latest release: \(v[0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*\)$/\1/p' "$tmp/job.log" | head -n 1)
	[ -n "$tag" ] || none "run $run names no latest OMP release"
	version=${tag#v}
	above "$version" "$tested" || none "OMP $version is not above TESTED $tested"

	passed="" failed="" other="" minimum_failed="" minimum_unconfirmed=""
	for t in $targets; do
		case $(job "contract against latest OMP ($t)" conclusion) in
		success) passed="$passed $t" ;;
		failure) failed="$failed $t" ;;
		*) other="$other $t" ;;
		esac
		case $(job "contract against OMP ($t)" conclusion) in
		success) ;;
		failure) minimum_failed="$minimum_failed $t" ;;
		*) minimum_unconfirmed="$minimum_unconfirmed $t" ;;
		esac
	done
	if [ -n "$failed" ]; then
		action=report
		{
			echo "Cataly's contract suite failed against stock OMP $tag in the $kind ci run on main (commit $sha): $url"
			echo
			echo "Failed on:$failed. Passed on:${passed:- none}.${other:+ Did not finish:$other.}"
			echo
			if [ -n "$minimum_failed" ]; then
				echo "Against the minimum OMP the same run also failed on:$minimum_failed, so main may be broken by itself."
			elif [ -z "$minimum_unconfirmed" ]; then
				echo "Against the minimum OMP the same run did not fail, so the failures below are new in $tag."
			fi
			if [ -n "$minimum_unconfirmed" ]; then
				echo "No completed minimum OMP comparison on:$minimum_unconfirmed."
			fi
			echo "The newest tested OMP is $tested (\`TESTED\` in \`src/omp/mod.rs\`)."
			for t in $failed; do failed_section "$t"; done
			echo
			echo "Opened by the omp follow workflow, and updated by each later run that still fails on $tag. Cataly adapts to OMP; it never patches it."
		} > "$tmp/body.md"
	elif [ -z "$other" ]; then
		action=bump
		{
			echo "Cataly's contract suite passed against stock OMP $tag on all five targets in the $kind ci run on main (commit $sha): $url"
			echo
			for t in $targets; do
				echo "- $t: $(job "contract against latest OMP ($t)" html_url)"
			done
			echo
			echo "This raises \`TESTED\` in \`src/omp/mod.rs\`, the newest OMP the contract suite passed on, from $tested to $version. \`cataly health\` uses it for its \"untested above\" note."
			echo
			echo "The omp follow workflow opened this pull request with \`GITHUB_TOKEN\`, so CI does not run on it by itself: the run above is the evidence that this release was tested. Close and reopen the pull request to run CI on it."
		} > "$tmp/body.md"
	else
		none "OMP $version: not every target finished (passed:${passed:- none}; other:$other)"
	fi
	note "OMP $version is above TESTED $tested: $action"
	delimiter="omp_follow_$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')"
	echo "action=$action"
	echo "version=$version"
	echo "body<<$delimiter"
	cat "$tmp/body.md"
	echo "$delimiter"
}

bump() {
	version=$1
	check_args "$1" "$2"
	above "$version" "$tested" || {
		note "TESTED is already $tested"
		return
	}
	title="Mark OMP v$version as tested"
	branch=omp/tested
	gh api "repos/$repo/pulls?state=all&head=${repo%%/*}:$branch&per_page=100" > "$tmp/pulls.json"
	open=$(jq -r 'map(select(.state == "open"))[0].number // empty' "$tmp/pulls.json")
	open_title=$(jq -r 'map(select(.state == "open"))[0].title // empty' "$tmp/pulls.json")
	declined=$(jq --arg t "$title" \
		'map(select(.state == "closed" and .merged_at == null and .title == $t)) | length' "$tmp/pulls.json")
	if [ -z "$open" ] && [ "$declined" != 0 ]; then
		note "the pull request for OMP v$version was closed without merging; left alone"
		return
	fi
	issue=$(open_issue "$version")
	{
		cat "$2"
		[ -z "$issue" ] || printf '\nCloses #%s.\n' "$issue"
	} > "$tmp/body.md"
	show "pull request body" "$tmp/body.md"
	if [ -n "$open" ] && [ "$open_title" = "$title" ]; then
		act gh pr edit "$open" -R "$repo" --body-file "$tmp/body.md"
		return
	fi
	numbers=$(echo "$version" | sed 's/\./, /g')
	sed "s/$constant/pub(crate) const TESTED: Version = Version($numbers);/" "$root/src/omp/mod.rs" > "$tmp/mod.rs"
	if $dry; then
		(cd "$root" && diff -u src/omp/mod.rs "$tmp/mod.rs") || true
	else
		cp "$tmp/mod.rs" "$root/src/omp/mod.rs"
	fi
	act git -C "$root" -c user.name="github-actions[bot]" \
		-c user.email="41898282+github-actions[bot]@users.noreply.github.com" \
		commit --quiet -m "$title" src/omp/mod.rs
	act git -C "$root" push --quiet --force origin "HEAD:refs/heads/$branch"
	if [ -n "$open" ]; then
		act gh pr edit "$open" -R "$repo" --title "$title" --body-file "$tmp/body.md"
	else
		act gh pr create -R "$repo" --base main --head "$branch" --title "$title" --body-file "$tmp/body.md"
	fi
}

report() {
	version=$1
	check_args "$1" "$2"
	above "$version" "$tested" || {
		note "TESTED is already $tested"
		return
	}
	show "issue body" "$2"
	issue=$(open_issue "$version")
	if [ -n "$issue" ]; then
		act gh issue edit "$issue" -R "$repo" --body-file "$2"
	else
		act gh issue create -R "$repo" --title "OMP v$version breaks the contract suite" --body-file "$2"
	fi
}

case $1 in
decide)
	[ $# -eq 2 ] || fail "$usage"
	decide "$2"
	;;
bump | report)
	[ $# -eq 3 ] || fail "$usage"
	"$1" "$2" "$3"
	;;
*) fail "$usage" ;;
esac
