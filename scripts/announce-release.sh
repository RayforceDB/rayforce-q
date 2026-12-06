#!/usr/bin/env bash
# Announce a release on Zulip, using the same releases bot as the other bindings.
#
#   ZULIP_BOT_API_KEY=... ./scripts/announce-release.sh VERSION [DEBUG]
#
# The message body is the matching docs/CHANGELOG.md section. Destination is
# overridable via ZULIP_STREAM / ZULIP_TOPIC (default: Announcements / Rayforce-Q).
# Pass DEBUG=1 to print the message instead of sending it.
set -euo pipefail

VERSION="${1:?usage: announce-release.sh VERSION [DEBUG]}"
DEBUG="${2:-}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
NOTES="$("${SCRIPT_DIR}/changelog-section.sh" "$VERSION")"

STREAM="${ZULIP_STREAM:-Announcements}"
TOPIC="${ZULIP_TOPIC:-Rayforce-Q}"

CONTENT="**New Rayforce-Q version v${VERSION} is released!**

${NOTES}"

if [ "$DEBUG" = 1 ]; then
  echo "stream=${STREAM} topic=${TOPIC}"
  echo "${CONTENT}"
  exit 0
fi
[ -n "${ZULIP_BOT_API_KEY:-}" ] || { echo "Error: ZULIP_BOT_API_KEY is not set" >&2; exit 1; }

# The key goes to curl on stdin (-K -), so it is in no process's arguments.
# --fail-with-body prints Zulip's reason when it rejects the message.
curl --fail-with-body -sS -X POST https://rayforcedb.zulipchat.com/api/v1/messages \
  -K - <<<"user = \"releases-bot@rayforcedb.zulipchat.com:${ZULIP_BOT_API_KEY}\"" \
  -d type=stream \
  --data-urlencode "to=${STREAM}" \
  --data-urlencode "topic=${TOPIC}" \
  --data-urlencode "content=${CONTENT}"

echo ""
echo "Announcement sent to Zulip (${STREAM} > ${TOPIC})"
