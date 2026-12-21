#!/usr/bin/env bash
#
# Verifies the PGP signatures, Sigstore signatures, and build provenance
# of a release: main jar, sources jar, javadoc jar, and POM.
#
# Requires curl, gpg, gh (authenticated), and cosign.

set -euo pipefail

PGP_FINGERPRINT="0A9AF2115F4687BD29803A206B73A36E6026DFCA"
KEYSERVER="https://keyserver.ubuntu.com"
OIDC_ISSUER="https://token.actions.githubusercontent.com"
MAVEN_REPOSITORY="https://repo1.maven.org/maven2"

usage() {
  cat <<EOF
Usage: $(basename "$0") [options] <groupId> <artifactId> <version>

Downloads the release files from Maven Central (or uses local files with --dir)
and checks their PGP signatures, Sigstore signatures, and build provenance.

Options:
  --dir <path>               Use local files (searched recursively) instead of Maven Central
  --repo <owner/repo>        Source repository (default: rabbitmq/rabbitmq-amqp-java-client)
  --signer-workflow <path>   Signer workflow, <owner>/<repo>/<path>
                             (default: <repo>/.github/workflows/reusable-maven-release.yml)
  --source-ref <ref>         Expected source ref (default: refs/tags/v<version>)
  --no-sigstore              Skip the Sigstore check
  --no-provenance            Skip the provenance check
  -h, --help                 Show this help

Example for a rehearsal:
  $(basename "$0") --dir ./rehearsal-files --source-ref refs/heads/main \\
    com.rabbitmq.client amqp-client 1.8.0-rehearsal.1
EOF
}

DIR=""
REPO="rabbitmq/rabbitmq-amqp-java-client"
SIGNER_WORKFLOW=""
SOURCE_REF=""
CHECK_SIGSTORE=true
CHECK_PROVENANCE=true

while [ $# -gt 0 ]; do
  case "$1" in
    --dir) DIR="$2"; shift 2 ;;
    --repo) REPO="$2"; shift 2 ;;
    --signer-workflow) SIGNER_WORKFLOW="$2"; shift 2 ;;
    --source-ref) SOURCE_REF="$2"; shift 2 ;;
    --no-sigstore) CHECK_SIGSTORE=false; shift ;;
    --no-provenance) CHECK_PROVENANCE=false; shift ;;
    -h|--help) usage; exit 0 ;;
    -*) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
    *) break ;;
  esac
done

if [ $# -ne 3 ]; then
  usage >&2
  exit 2
fi

GROUP_ID="$1"
ARTIFACT_ID="$2"
VERSION="$3"
SIGNER_WORKFLOW="${SIGNER_WORKFLOW:-$REPO/.github/workflows/reusable-maven-release.yml}"
SOURCE_REF="${SOURCE_REF:-refs/tags/v$VERSION}"
SIGNER_IDENTITY="https://github.com/$SIGNER_WORKFLOW@$SOURCE_REF"

REQUIRED_COMMANDS="curl gpg"
if [ "$CHECK_SIGSTORE" = true ]; then REQUIRED_COMMANDS="$REQUIRED_COMMANDS cosign"; fi
if [ "$CHECK_PROVENANCE" = true ]; then REQUIRED_COMMANDS="$REQUIRED_COMMANDS gh"; fi
for command in $REQUIRED_COMMANDS; do
  if ! command -v "$command" > /dev/null; then
    echo "Missing required command: $command" >&2
    exit 2
  fi
done

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT
export GNUPGHOME="$WORK_DIR/gnupg"
mkdir -m 700 "$GNUPGHOME"

FILES="$ARTIFACT_ID-$VERSION.jar $ARTIFACT_ID-$VERSION-sources.jar $ARTIFACT_ID-$VERSION-javadoc.jar $ARTIFACT_ID-$VERSION.pom"
SUFFIXES=".asc"
if [ "$CHECK_SIGSTORE" = true ]; then SUFFIXES="$SUFFIXES .sigstore.json"; fi

FAILURES=0
SUMMARY=""

record() {
  # file, check, result, detail
  SUMMARY="$SUMMARY$(printf '%-50s %-11s %-4s %s' "$1" "$2" "$3" "$4")"$'\n'
  if [ "$3" = "FAIL" ]; then FAILURES=$((FAILURES + 1)); fi
}

fetch() {
  local name="$1"
  if [ -n "$DIR" ]; then
    local found
    found="$(find "$DIR" -type f -name "$name" | head -n 1)"
    [ -n "$found" ] && cp "$found" "$WORK_DIR/$name"
  else
    local group_path
    group_path="$(echo "$GROUP_ID" | tr '.' '/')"
    curl --silent --show-error --fail --location \
      --output "$WORK_DIR/$name" \
      "$MAVEN_REPOSITORY/$group_path/$ARTIFACT_ID/$VERSION/$name" 2> /dev/null
  fi
}

echo "Release:          $GROUP_ID:$ARTIFACT_ID:$VERSION"
echo "Source:           ${DIR:-$MAVEN_REPOSITORY}"
echo "PGP key:          $PGP_FINGERPRINT"
echo "Signer identity:  $SIGNER_IDENTITY"
echo "Source repo/ref:  $REPO $SOURCE_REF"
echo

echo "Importing the PGP key from $KEYSERVER"
if ! curl --silent --show-error --fail --location \
    "$KEYSERVER/pks/lookup?op=get&options=mr&search=0x$PGP_FINGERPRINT" \
    | gpg --batch --quiet --import > /dev/null 2>&1; then
  echo "Could not import the PGP key $PGP_FINGERPRINT" >&2
  exit 1
fi

for file in $FILES; do
  if ! fetch "$file"; then
    record "$file" "download" "FAIL" "file not found"
    continue
  fi
  for suffix in $SUFFIXES; do
    if ! fetch "$file$suffix"; then
      : > "$WORK_DIR/$file$suffix.missing"
    fi
  done

  # PGP: valid signature from the pinned key (signing key or its primary key)
  if [ -f "$WORK_DIR/$file.asc.missing" ]; then
    record "$file" "pgp" "FAIL" "no .asc file"
  else
    status="$(gpg --batch --status-fd 1 --verify "$WORK_DIR/$file.asc" "$WORK_DIR/$file" 2> /dev/null || true)"
    validsig="$(echo "$status" | awk '$2 == "VALIDSIG" { print $3, $NF }')"
    if [ -z "$validsig" ]; then
      record "$file" "pgp" "FAIL" "invalid signature"
    elif echo " $validsig " | grep -q " $PGP_FINGERPRINT "; then
      record "$file" "pgp" "PASS" ""
    else
      record "$file" "pgp" "FAIL" "signed by another key: $validsig"
    fi
  fi

  # Sigstore: signature of the file by the expected workflow, repository, and ref
  if [ "$CHECK_SIGSTORE" = true ]; then
    if [ -f "$WORK_DIR/$file.sigstore.json.missing" ]; then
      record "$file" "sigstore" "FAIL" "no .sigstore.json file"
    elif cosign verify-blob \
        --bundle "$WORK_DIR/$file.sigstore.json" \
        --certificate-identity "$SIGNER_IDENTITY" \
        --certificate-oidc-issuer "$OIDC_ISSUER" \
        --certificate-github-workflow-repository "$REPO" \
        --certificate-github-workflow-ref "$SOURCE_REF" \
        "$WORK_DIR/$file" > "$WORK_DIR/cosign.log" 2>&1; then
      record "$file" "sigstore" "PASS" ""
    else
      record "$file" "sigstore" "FAIL" "$(tail -n 1 "$WORK_DIR/cosign.log")"
    fi
  else
    record "$file" "sigstore" "SKIP" ""
  fi

  # Provenance: GitHub attestation from the expected workflow, repository, and ref
  if [ "$CHECK_PROVENANCE" = true ]; then
    if gh attestation verify "$WORK_DIR/$file" \
        --repo "$REPO" \
        --signer-workflow "$SIGNER_WORKFLOW" \
        --source-ref "$SOURCE_REF" \
        --cert-oidc-issuer "$OIDC_ISSUER" \
        --deny-self-hosted-runners > "$WORK_DIR/gh.log" 2>&1; then
      record "$file" "provenance" "PASS" ""
    else
      record "$file" "provenance" "FAIL" "$(grep -v '^[[:space:]]*$' "$WORK_DIR/gh.log" | tail -n 1)"
    fi
  else
    record "$file" "provenance" "SKIP" ""
  fi
done

echo
printf '%-50s %-11s %-4s %s\n' "FILE" "CHECK" "RESULT" ""
printf '%s' "$SUMMARY"
echo
if [ "$FAILURES" -gt 0 ]; then
  echo "FAILED: $FAILURES check(s) failed"
  exit 1
fi
echo "OK: all checks passed"
