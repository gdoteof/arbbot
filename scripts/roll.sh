#!/usr/bin/env bash
# Add the new instances of the recurring market families and put them live.
#
#   scripts/roll.sh          add, restart, verify
#   scripts/roll.sh --dry    print what would be added; change nothing
#
# `arb-roll --write` appends the new pairs to config/registry.yaml (and their
# entry cutoffs to config/exit-blackouts.roll.yaml first). The recorder and the
# trader read the registry once, when they start, so a new pair goes live by
# restarting both: recorder first, the trader only after the recorder has its
# books back, because a trader that starts against an empty feed reads every
# book as stale. With nothing new to add, nothing is restarted.
#
# A unit that is stopped is left stopped: this never starts a trader somebody
# stopped on purpose.
#
# If the trader does not come back with the new registry, the registry is put
# back as it was, the trader restarted on it, and data/roll/failed written.
# While that file exists this script does nothing and exits 1: a roll that
# failed once is not retried until a person has read why and removed the file.
#
# Exit codes: 0 nothing to add, or added and verified live. 1 anything else.

set -uo pipefail
cd "$(dirname "$0")/.." || exit 1

BIN=rust/target/release/arb-roll
STATE=data/roll
REPORT=$STATE/last.json
PENDING=$STATE/pending      # pairs are in the registry and not yet live
FAILED=$STATE/failed
RECORDER=arbbot-recorder.service
TRADER=arbbot-trader-m3.service
DASH=arbbot-dash-rs.service

if [[ ${1:-} == --dry ]]; then
  exec "$BIN"
fi
[[ $# -eq 0 ]] || { echo "usage: roll.sh [--dry]" >&2; exit 1; }

say() { echo "[roll] $*"; }

# journal_has UNIT SINCE PATTERN: the unit has logged PATTERN since SINCE.
journal_has() {
  journalctl --user -u "$1" --since "$2" --no-pager -o cat 2>/dev/null | grep -qE "$3"
}

# wait_for UNIT SINCE PATTERN SECONDS
wait_for() {
  local deadline=$(( SECONDS + $4 ))
  until journal_has "$1" "$2" "$3"; do
    (( SECONDS < deadline )) || return 1
    sleep 5
  done
}

active() { systemctl --user is-active --quiet "$1"; }

mkdir -p "$STATE"
exec 9>"$STATE/lock"
flock -n 9 || { say "another roll is running"; exit 0; }

if [[ -e $FAILED ]]; then
  say "stopped: an earlier roll failed and nobody has cleared it."
  cat "$FAILED"
  say "read the above, then remove $FAILED to let rolls run again."
  exit 1
fi

"$BIN" --write --report "$REPORT" || { say "arb-roll failed; nothing restarted"; exit 1; }

added=$(jq '.added | length' "$REPORT")
backup=$(jq -r '.registry_backup // empty' "$REPORT")
want=$(( $(jq '.pairs_before' "$REPORT") + added ))
if (( added > 0 )); then
  # Kept until the new pairs are verified live, so a run that dies between the
  # write and the restart is finished by the next one.
  printf '%s\n' "$backup" > "$PENDING"
elif [[ -e $PENDING ]]; then
  say "finishing an earlier roll that was written and never went live"
  backup=$(cat "$PENDING")
else
  exit 0
fi
say "$want pairs in the registry; restarting to load them"

fail() {
  { date -u +%FT%TZ; echo "$*"; echo "report: $REPORT"; } > "$FAILED"
  say "FAILED: $*"
  exit 1
}

# ---- recorder: subscribe to the new markets ----
t0="@$(date +%s)"
if active "$RECORDER"; then
  systemctl --user restart "$RECORDER" || fail "the recorder would not restart"
  wait_for "$RECORDER" "$t0" 'arb-recorder up' 120 || fail "the recorder did not come up; the trader was not touched"
  # Markets a socket does not stream get one REST snapshot; the line below ends
  # that burst. A recorder with nothing to seed never prints it, so its absence
  # after three minutes is not a failure.
  wait_for "$RECORDER" "$t0" '\[pmus-seed\] seeded [0-9]+ book' 180 || say "no seeding line after 3 minutes; going on"
  sleep 20
  active "$RECORDER" || fail "the recorder died after restarting; the trader was not touched"
else
  say "$RECORDER is not running; left alone"
fi

# ---- trader: load the new registry ----
if active "$TRADER"; then
  t1="@$(date +%s)"
  systemctl --user restart "$TRADER"
  if ! wait_for "$TRADER" "$t1" "\[gate\] $want relationships" 300; then
    # It read something other than the registry just written, or did not start.
    # Put the registry back and bring the trader up on what it ran before.
    if [[ -n $backup && -f $backup ]]; then
      cp "$backup" config/.registry.yaml.roll-restore && mv config/.registry.yaml.roll-restore config/registry.yaml
      rm -f "$PENDING"
      t2="@$(date +%s)"
      systemctl --user restart "$TRADER"
      wait_for "$TRADER" "$t2" '\[gate\] [0-9]+ relationships' 300 \
        || fail "the trader did not load $want pairs, and did not come back on the restored registry ($backup) either. IT MAY BE DOWN."
      fail "the trader did not load $want pairs; registry restored from $backup and the trader is back up on it"
    fi
    fail "the trader did not load $want pairs and there is no backup to restore. IT MAY BE DOWN."
  fi
  for venue in PolymarketUs Kalshi; do
    wait_for "$TRADER" "$t1" "\[exec\] $venue: book is clean" 300 \
      || fail "the trader loaded $want pairs but never reported the $venue book clean after restarting; check for orders that outlived the restart"
  done
else
  say "$TRADER is not running; left alone. It will read the new registry when it is started."
fi

rm -f "$PENDING"
# The dashboard resolves pairs through arb-core, like the trader.
systemctl --user try-restart "$DASH" || say "the dashboard would not restart"
say "live: $want pairs ($added new)"
