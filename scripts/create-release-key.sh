#!/usr/bin/env bash
# Creates a release keystore for signing Android packages.
#
# Usage: create-release-key.sh [keystore-path]
#
# The keystore and key passwords are read from XTRANS_KEYSTORE_PASSWORD and
# XTRANS_KEY_PASSWORD, falling back to a generated random value that is
# printed once at the end. Keep that value; without it the key cannot be used.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
KEYSTORE="${1:-$ROOT/android-native/release.keystore}"
ALIAS="${XTRANS_KEY_ALIAS:-xtrans}"
VALIDITY_DAYS=36500

if [[ -e "$KEYSTORE" ]]; then
  echo "refusing to overwrite $KEYSTORE" >&2
  exit 1
fi

STORE_PASSWORD="${XTRANS_KEYSTORE_PASSWORD:-}"
if [[ -z "$STORE_PASSWORD" ]]; then
  STORE_PASSWORD="$(openssl rand -base64 24 | tr -d '/+=' | cut -c1-20)"
  GENERATED=1
fi

keytool -genkeypair -v \
  -keystore "$KEYSTORE" \
  -storepass "$STORE_PASSWORD" \
  -keypass "$STORE_PASSWORD" \
  -alias "$ALIAS" \
  -keyalg RSA -keysize 4096 -validity "$VALIDITY_DAYS" \
  -dname "CN=xtrans, OU=xtrans, O=xtrans, L=Unknown, ST=Unknown, C=Unknown"

echo
echo "keystore: $KEYSTORE"
echo "alias:    $ALIAS"
if [[ -n "${GENERATED:-}" ]]; then
  echo "password: $STORE_PASSWORD"
fi
echo
echo "Next: export XTRANS_KEYSTORE_PASSWORD, XTRANS_KEY_ALIAS=$ALIAS, and"
echo "XTRANS_KEYSTORE=$KEYSTORE before running 'just android'."
