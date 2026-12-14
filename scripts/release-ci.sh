#!/usr/bin/env bash
# Read-only CI gate for a tagged release. Never starts or reruns CI.
set -euo pipefail

api="repos/$GITHUB_REPOSITORY/actions"
required=$(jq -nc '["targets", "cargo deny"] + (["linux-x64", "linux-arm64", "darwin-arm64", "windows-x64"]
    | map("build (\(.))", "build with voice (\(.))", "release build (\(.))", "contract against OMP (\(.))", "contract against latest OMP (\(.))", "release smoke (\(.))"))')
runs=$(gh api "$api/workflows/ci.yml/runs?head_sha=$GITHUB_SHA&per_page=100" |
    jq -r --arg sha "$GITHUB_SHA" '.workflow_runs[]
        | select(.head_sha == $sha and ((.event == "push" and .head_branch == "main") or .event == "workflow_dispatch"))
        | [.id, .html_url, .status, .conclusion] | @tsv')

active=""
failed=""
while IFS=$'\t' read -r id url status conclusion; do
    [[ -n $id ]] || continue
    if [[ $status != completed ]]; then
        printf 'CI %s is %s\n' "$url" "$status"
        active=$url
        continue
    fi
    if [[ $conclusion != success && $conclusion != failure && $conclusion != timed_out ]]; then
        printf 'CI %s ended %s\n' "$url" "$conclusion"
        continue
    fi
    jobs=$(gh api "$api/runs/$id/jobs?per_page=100")
    # An all-platform dispatch can fail solely on Intel Mac. Never disregard an
    # unexplained run failure, a cancelled run or a failure on another platform.
    if [[ $conclusion != success ]]; then
        failed=$url
        if ! jq -e '
            [.jobs[] | select(.conclusion != "success" and .conclusion != "skipped")]
            | length > 0 and all(.[]; (.name | endswith(" (darwin-x64)")) and
                (.conclusion == "failure" or .conclusion == "timed_out"))
        ' <<< "$jobs" >/dev/null; then
            printf 'CI %s ended %s\n' "$url" "$conclusion"
            continue
        fi
    fi
    # Apple Silicon shares a runner. A skipped smoke step must not count as a pass.
    missing=$(jq -r --argjson required "$required" '
        $required - [.jobs[] | select(.conclusion == "success") |
            if .name == "release build (darwin-arm64)" then
                .name, (.steps[]? | select(.name == "release smoke (darwin-arm64)" and .conclusion == "success") | .name)
            elif .name != "release smoke (darwin-arm64)" then .name else empty end
        ] | join(", ")' <<< "$jobs")
    if [[ -z $missing ]]; then
        printf '::notice title=CI reused::%s\n' "$url"
        printf "CI: all required jobs passed in %s on \`%s\` (run: %s).\n" "$url" "$GITHUB_SHA" "$conclusion" >> "$GITHUB_STEP_SUMMARY"
        exit 0
    fi
    printf 'CI %s did not pass every required job; missing: %s\n' "$url" "$missing"
done <<< "$runs"

if [[ -n $active ]]; then
    printf '::error::CI is already running: %s. Let it finish, then rerun the failed release jobs.\n' "$active"
elif [[ -n $failed ]]; then
    printf '::error::CI did not pass: %s. Resolve its failures; rerun failed CI jobs, then the release.\n' "$failed"
else
    printf '::error::No green full CI for %s. Run ci.yml on %s with os=release, then rerun the failed release jobs.\n' \
        "$GITHUB_SHA" "$GITHUB_REF_NAME"
fi
exit 1
