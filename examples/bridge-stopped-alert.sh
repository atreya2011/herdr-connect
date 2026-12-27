#!/usr/bin/env bash
set -euo pipefail

: "${STATE_DIRECTORY:?}" "${SLACK_BOT_TOKEN:?}" "${SLACK_OWNER_ID:?}"

failed=0
for unit in herdr-connect-slack.service herdr-connect.service; do
  sent="$STATE_DIRECTORY/$unit"
  if systemctl --user --quiet is-active "$unit" || { sleep 20; systemctl --user --quiet is-active "$unit"; }; then
    rm -f "$sent"
    continue
  fi
  if [[ -n $(find "$sent" -mmin -1435 2>/dev/null) ]]; then
    continue
  fi
  case $unit in
    herdr-connect-slack.service) chat=Slack ;;
    herdr-connect.service) chat=Discord ;;
  esac
  answer=$(jq -n --arg text "<@$SLACK_OWNER_ID> The $chat bridge is stopped, so agent messages are not reaching $chat. Start it with: systemctl --user enable --now $unit" '{channel: "bridge-alerts", text: $text}' |
    curl -sS --fail --max-time 30 -H 'Content-Type: application/json; charset=utf-8' -H @<(printf 'Authorization: Bearer %s' "$SLACK_BOT_TOKEN") --data-binary @- https://slack.com/api/chat.postMessage) || answer='{}'
  if [[ $(jq -r .ok <<<"$answer") == true ]]; then
    touch "$sent"
  else
    printf 'alert for %s failed: %s\n' "$unit" "$(jq -r '.error // "no answer"' <<<"$answer")" >&2
    failed=1
  fi
done
exit "$failed"
