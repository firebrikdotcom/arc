#!/usr/bin/env bash
# Ensures the canonical Docsify guide retains current release and routing facts.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

fail=0

require() {
  local pattern="$1" path="$2" description="$3"
  if ! grep -Fqr -- "$pattern" "$path"; then
    echo "STALE DOCUMENTATION: $description ($path must contain: $pattern)" >&2
    fail=1
  fi
}

forbid() {
  local pattern="$1" path="$2" description="$3"
  if grep -Fqr -- "$pattern" "$path"; then
    echo "STALE DOCUMENTATION: $description ($path must not contain: $pattern)" >&2
    fail=1
  fi
}

# Crate versions in the docs are checked by scripts/crates.py check.
require "The routing generator, config" docs/packages.md "implemented routing overview"
require "routing integration suite publishes through" docs/event-handlers.md "routing integration coverage"

# The completed routing claims must continue to point at real implementation
# artifacts, rather than merely agree with each other.
require "async fn benthos_routes_nats_event_to_arc_projection_handler" crates/arc-app/tests/benthos_projection_routing.rs "Benthos projection integration test"
require "input:" config/benthos/generated/events.yaml "generated Benthos pipeline"
require "make benthos-config-check" .github/workflows/ci.yml "Benthos freshness CI gate"

forbid "NATS publishing and Benthos (Redpanda Connect) event routing are still being completed" docs "obsolete routing work-in-progress claim"
forbid "The remaining routing integration test should publish" docs "obsolete routing test claim"

# Arc has no device sync: the pages a mobile developer reads first must say so.
for page in README.md docs/android.md docs/ffi.md crates/arc-ffi/README.md docs/mobile-rune.md; do
  require "does not sync" "$page" "storage is local to the device"
done

if [ "$fail" -ne 0 ]; then
  exit 1
fi

echo "check-documentation-freshness: OK: documentation and routing status match source."
