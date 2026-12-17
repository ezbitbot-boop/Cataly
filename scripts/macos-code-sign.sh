#!/usr/bin/env bash
# Sign and notarize the reproducible macOS build before the job records its final digest.
set -euo pipefail

fail() { printf 'macOS release: %s\n' "$*" >&2; exit 1; }
[[ $# == 1 && -f $1 ]] || fail 'expected one Mach-O executable'

team=${CATALY_MACOS_TEAM_ID:-}
certificate=${CATALY_MACOS_CERTIFICATE:-}
password=${CATALY_MACOS_CERTIFICATE_PASSWORD:-}
notary_key=${CATALY_MACOS_NOTARY_KEY:-}
notary_key_id=${CATALY_MACOS_NOTARY_KEY_ID:-}
notary_issuer=${CATALY_MACOS_NOTARY_ISSUER_ID:-}
unset CATALY_MACOS_CERTIFICATE CATALY_MACOS_CERTIFICATE_PASSWORD CATALY_MACOS_NOTARY_KEY
# A release tag with no Apple setting at all keeps the unsigned build, as 0.2.15 did, and says so.
# Any Apple setting means signing is intended: it must be complete, and every Apple step must pass.
if [[ ${GITHUB_REF:-} == refs/tags/v* &&
    -z $team$certificate$password$notary_key$notary_key_id$notary_issuer ]]; then
    printf '::warning::Apple signing is not configured: both macOS builds of Cataly %s lack a Developer ID signature and Apple notarization. Say so in the release notes; macOS may require approval or renewed privacy permissions.\n' "${GITHUB_REF#refs/tags/}"
    exit 0
fi
[[ $team =~ ^[A-Z0-9]{10}$ && -n $certificate ]] || fail 'configure the 10-character team ID and PKCS#12 certificate together'
[[ -n $notary_key && -n $notary_key_id && -n $notary_issuer ]] ||
    fail 'configure the App Store Connect team API key, its key ID and its issuer ID'
[[ $(uname -s) == Darwin ]] || fail 'requires macOS'

umask 077
work=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/cataly-codesign.XXXXXX")
keychain="$work/signing.keychain-db"
cleanup() {
    local failed=0
    if [[ -e $keychain ]]; then
        /usr/bin/security delete-keychain "$keychain" || failed=$?
    fi
    rm -rf -- "$work" || failed=$?
    return "$failed"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

key_password=$(/usr/bin/openssl rand -hex 32)
printf '%s' "$certificate" | /usr/bin/base64 -D -o "$work/signing.p12"
/usr/bin/security create-keychain -p "$key_password" "$keychain"
/usr/bin/security unlock-keychain -p "$key_password" "$keychain"
/usr/bin/security import "$work/signing.p12" -f pkcs12 -P "$password" -k "$keychain" -T /usr/bin/codesign
rm -f -- "$work/signing.p12"
/usr/bin/security set-key-partition-list -S apple-tool:,apple: -s -k "$key_password" "$keychain" >/dev/null
identity=$(/usr/bin/security find-identity -v -p codesigning "$keychain" | awk '/"Developer ID Application: / {print $2}')
[[ $identity =~ ^[A-Fa-f0-9]{40}$ ]] || fail 'expected exactly one valid Developer ID Application identity'

identifier=dev.cataly.hub
requirement="identifier \"$identifier\" and anchor apple generic and certificate 1[field.1.2.840.113635.100.6.2.6] exists and certificate leaf[field.1.2.840.113635.100.6.1.13] exists and certificate leaf[subject.OU] = \"$team\""
/usr/bin/codesign --force --sign "$identity" --keychain "$keychain" --identifier "$identifier" \
    --options runtime --timestamp --requirements "=designated => $requirement" -- "$1"
/usr/bin/codesign --verify --strict --test-requirement "=$requirement" -- "$1"

# The ZIP is only the submission carrier. Older installers and the npm package still get
# the same Mach-O bytes. Standalone executables cannot be stapled; Gatekeeper looks up the
# accepted ticket online by the executable's code-directory hash.
printf '%s' "$notary_key" | /usr/bin/base64 -D -o "$work/AuthKey.p8"
/usr/bin/ditto -c -k --keepParent "$1" "$work/cataly.zip"
if ! /usr/bin/xcrun notarytool submit "$work/cataly.zip" --wait --output-format json \
    --key "$work/AuthKey.p8" --key-id "$notary_key_id" --issuer "$notary_issuer" >"$work/notary.json"; then
    cat "$work/notary.json"
    fail 'notarytool submit failed'
fi
cat "$work/notary.json"
[[ $(/usr/bin/plutil -extract status raw -o - "$work/notary.json") == Accepted ]] ||
    fail 'Apple did not accept the notarization submission'
