#!/usr/bin/env bash
# Add the new instances of the recurring market families and put them live.
#
#   scripts/roll.sh                  add, restart, verify
#   scripts/roll.sh --dry            print what would be added; change nothing
#   scripts/roll.sh --keep-settled   add, and move no settled pair out
#
# `arb-roll --write` appends the new pairs to config/registry.yaml (and their
# entry cutoffs to config/exit-blackouts.roll.yaml first), and in the same
# write moves the pairs that have settled on both venues and hold no open lot
# to config/registry-settled.yaml. The recorder and the
# trader read the registry once, when they start, so a new pair goes live by
# restarting both: recorder first, the trader only after the recorder has its
# books back, because a trader that starts against an empty feed reads every
# book as stale. With nothing new to add, nothing is restarted.
#
# Nothing is restarted unless BOTH are running: this never starts a trader
# somebody stopped on purpose, and restarting the trader would start a stopped
# recorder (its unit wants it). The pairs stay written and go live at the next
# run that finds both up.
#
# The trader must come back having read the new registry AND say that it reads
# the roller's cutoffs (its `[roll]` line; a build older than arb-roll prints
# none and would quote rolled pairs with no cutoff), naming the same families
# arb-roll rolls (a trader built before a family was added cannot date that
# family's pairs and would quote them with no hurdle). If it does not, the
# registry is put back, provided it is still byte for byte the file this run
# wrote, and the trader restarted on it. The settled pairs that run moved out
# come back with it and leave again at the next roll; the archive already
# holds them and is not given them twice. Any failure writes data/roll/failed.
# While that file exists this script does nothing and exits 1: a roll that
# failed once is not retried until a person has read why and removed the file.
#
# Exit codes: 0 nothing to add, or added and verified live, or waiting for a
# stopped unit. 1 anything else.

set -uo pipefail
cd "$(dirname "$0")/.." || exit 1

BIN=rust/target/release/arb-roll
REGISTRY=config/registry.yaml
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
KEEP=()
[[ ${1:-} == --keep-settled ]] && { KEEP=(--keep-settled); shift; }
[[ $# -eq 0 ]] || { echo "usage: roll.sh [--dry | --keep-settled]" >&2; exit 1; }

say() { echo "[roll.sh] $*"; }

# journal_has UNIT SINCE PATTERN: the unit has logged PATTERN since SINCE.
# Counts every match: `grep -q` would stop reading at the first one, and under
# pipefail the broken pipe reads as "not found" once the journal is large.
journal_has() {
  local n
  n=$(journalctl --user -u "$1" --since "$2" --no-pager -o cat 2>/dev/null | grep -cE "$3")
  [[ ${n:-0} -gt 0 ]]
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

"$BIN" --write --report "$REPORT" "${KEEP[@]}" || { say "arb-roll failed; nothing restarted"; exit 1; }

added=$(jq '.added | length' "$REPORT")
moved_out=$(jq '(.moved_out // []) | length' "$REPORT")
# The families this arb-roll build rolls; the trader must name the same ones.
stems=$(jq -r '(.stems // []) | join(" ")' "$REPORT")
want=$(( $(jq '.pairs_before' "$REPORT") + added - moved_out ))
backup=
wrote=
if (( added > 0 )); then
  backup=$(jq -r '.registry_backup // empty' "$REPORT")
  # The file this run wrote. The registry is only ever put back over exactly
  # this, so an edit somebody makes while the restarts run is never undone.
  wrote=$(sha256sum < "$REGISTRY")
  date -u +%FT%TZ > "$PENDING"
elif [[ -e $PENDING ]]; then
  say "finishing the roll of $(cat "$PENDING"), which was written and never went live"
else
  exit 0
fi

if ! active "$RECORDER" || ! active "$TRADER"; then
  say "the recorder or the trader is not running, so nothing is restarted."
  say "$want pairs are in the registry; they go live at the next roll that finds both up."
  exit 0
fi
say "$want pairs in the registry; restarting to load them"

fail() {
  { date -u +%FT%TZ; echo "$*"; echo "report: $REPORT"; } > "$FAILED"
  say "FAILED: $*"
  exit 1
}

# Put the registry back as it was before this run's roll. Only for the file
# this run wrote: never in a run that is finishing an older roll, and never
# over a registry that has changed since.
restore() {
  [[ -n $wrote && -n $backup && -f $backup ]] || return 1
  [[ $(sha256sum < "$REGISTRY") == "$wrote" ]] || return 1
  cp "$backup" config/.registry.yaml.roll-restore && mv config/.registry.yaml.roll-restore "$REGISTRY"
}

# ---- recorder: subscribe to the new markets ----
t0="@$(date +%s)"
systemctl --user restart "$RECORDER" || fail "the recorder would not restart; the trader was not touched"
wait_for "$RECORDER" "$t0" 'arb-recorder up' 120 || fail "the recorder did not come up; the trader was not touched"
# Markets a socket does not stream get one REST snapshot; the line below ends
# that burst. A recorder with nothing to seed never prints it, so its absence
# after three minutes is not a failure.
wait_for "$RECORDER" "$t0" '\[pmus-seed\] seeded [0-9]+ book' 180 || say "no seeding line after 3 minutes; going on"
sleep 20
active "$RECORDER" || fail "the recorder died after restarting; the trader was not touched"

# ---- trader: load the new registry ----
t1="@$(date +%s)"
systemctl --user restart "$TRADER"
if ! wait_for "$TRADER" "$t1" "\[gate\] $want relationships" 300 \
  || ! wait_for "$TRADER" "$t1" "\[roll\] [0-9]+ rolled pair\(s\).*; stems: $stems\$" 120; then
  what="the trader did not come up on the $want-pair registry saying it reads the roller's cutoffs for the families [$stems]"
  if restore; then
    rm -f "$PENDING"
    t2="@$(date +%s)"
    systemctl --user restart "$TRADER"
    wait_for "$TRADER" "$t2" '\[gate\] [0-9]+ relationships' 300 \
      || fail "$what, and did not come back on the restored registry ($backup) either. IT MAY BE DOWN."
    fail "$what; the registry was restored from $backup and the trader is back up on it"
  fi
  fail "$what. The registry was NOT put back (it is not the file this run wrote, or there is no backup). CHECK THE TRADER NOW."
fi
rm -f "$PENDING"
journal_has "$TRADER" "$t1" '\[roll\] [0-9]+ rolled pair\(s\), 0 without a cutoff row' \
  || say "WARNING: the trader reports rolled pairs with no cutoff row; it takes no entries on those. See its [roll] line."

for venue in PolymarketUs Kalshi; do
  wait_for "$TRADER" "$t1" "\[exec\] $venue: book is clean" 300 \
    || fail "the trader loaded $want pairs but never reported the $venue book clean after restarting; check for orders that outlived the restart"
done

# The dashboard resolves pairs through arb-core, like the trader.
systemctl --user try-restart "$DASH" || say "the dashboard would not restart"
say "live: $want pairs ($added new, $moved_out settled moved out)"

# Every roll that adds pairs leaves a copy of the registry; keep the last ten.
mapfile -t stale < <(ls -1t "$REGISTRY".bak-roll-* 2>/dev/null | tail -n +11)
(( ${#stale[@]} == 0 )) || rm -f -- "${stale[@]}"
