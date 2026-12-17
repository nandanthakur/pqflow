#!/usr/bin/env bash
# Create a container in Azurite through the Blob REST API, signed with the
# emulator's well-known account key. Usage: create-azurite-container.sh HOST:PORT NAME
set -euo pipefail

endpoint="${1:?usage: $0 HOST:PORT CONTAINER}"
container="${2:?usage: $0 HOST:PORT CONTAINER}"
account=devstoreaccount1
key=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==
version=2021-08-06
date="$(LC_ALL=C date -u '+%a, %d %b %Y %H:%M:%S GMT')"

# VERB, 11 empty standard headers, x-ms-* headers, then the resource (the
# emulator's account name appears in the URL path as well).
string_to_sign="$(printf 'PUT\n\n\n\n\n\n\n\n\n\n\n\nx-ms-date:%s\nx-ms-version:%s\n/%s/%s/%s\nrestype:container' \
  "$date" "$version" "$account" "$account" "$container")"
hex_key="$(printf '%s' "$key" | openssl base64 -d -A | od -An -vtx1 | tr -d ' \n')"
signature="$(printf '%s' "$string_to_sign" | openssl dgst -sha256 -mac HMAC -macopt "hexkey:$hex_key" -binary | openssl base64 -A)"

for _ in $(seq 1 30); do
  curl -s -o /dev/null "http://$endpoint/" && break
  sleep 1
done
# `-H 'Content-Type:'` drops the form content type curl adds to `-d ''`: it is part
# of the string to sign, which has an empty Content-Type line.
status="$(curl -s -o /dev/null -w '%{http_code}' -X PUT -d '' -H 'Content-Type:' \
  -H "x-ms-date: $date" -H "x-ms-version: $version" \
  -H "Authorization: SharedKey $account:$signature" \
  "http://$endpoint/$account/$container?restype=container")"
# 409 means the container already exists.
case "$status" in
  201|409) echo "container $container ready" ;;
  *) echo "creating container $container failed: HTTP $status" >&2; exit 1 ;;
esac
