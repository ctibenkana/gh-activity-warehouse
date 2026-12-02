#!/usr/bin/env bash
# One streaming session: poll GitHub's live events feed into Kafka for a while
# and load the topic into the warehouse at the same time.
#
#   scripts/streaming_session.sh <topic> [seconds]
#
# Needs a broker at $GHAW_KAFKA_BOOTSTRAP (default localhost:9092). Use a topic
# name that is new for every broker: see docs/design-notes/09.
set -euo pipefail

topic="${1:?usage: streaming_session.sh <topic> [seconds]}"
seconds="${2:-240}"
if ! [[ "$seconds" =~ ^[0-9]{1,4}$ ]]; then
  echo "seconds must be a number up to 9999" >&2
  exit 2
fi

logs="$(mktemp -d)"
producer=""
cleanup() {
  if [[ -n "$producer" ]]; then kill "$producer" 2>/dev/null || true; fi
  rm -rf "$logs"
}
trap cleanup EXIT

# The producer polls in the background while the consumer loads the topic. The
# consumer stops once the topic has been quiet for longer than the gap between
# two polls, which happens shortly after the producer finishes.
uv run ghaw stream produce-live --topic "$topic" --seconds "$seconds" \
  > "$logs/producer.log" 2>&1 &
producer=$!
uv run ghaw stream consume --topic "$topic" --idle-seconds 90 \
  --max-seconds "$((seconds + 300))" | tee "$logs/consumer.log"

producer_status=0
wait "$producer" || producer_status=$?
producer=""
cat "$logs/producer.log"
uv run ghaw stream prune --keep-days 7

if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  {
    echo '### Streaming session'
    echo '```'
    echo '# producer'
    cat "$logs/producer.log"
    echo '# consumer'
    cat "$logs/consumer.log"
    echo '```'
  } >> "$GITHUB_STEP_SUMMARY"
fi
exit "$producer_status"
