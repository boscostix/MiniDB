#!/usr/bin/env bash
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
baseline=${MINIDB_BASELINE:-65cdbb6}
trials=${MINIDB_TRIALS:-3}
operations=${MINIDB_GROUP_OPS:-2048}
scratch=$(mktemp -d "${TMPDIR:-/tmp}/minidb-group.XXXXXX")
trap 'rm -rf "$scratch"' EXIT
scratch=$(cd "$scratch" && pwd -P)

mkdir -p "$scratch/baseline/examples"
git -C "$repo" archive "$baseline" | tar -x -C "$scratch/baseline"
cp "$repo/examples/group_commit.rs" "$scratch/baseline/examples/group_commit.rs"
for variant in baseline group_commit; do
    source_root="$scratch/baseline"
    if [[ "$variant" == group_commit ]]; then source_root=$repo; fi
    CARGO_TARGET_DIR="$scratch/target-$variant" cargo build --manifest-path "$source_root/Cargo.toml" --release --locked --example group_commit >&2
done

host=$(uname -s)
if [[ "$host" == Darwin ]]; then
    cc -std=c11 -Wall -Wextra -Werror -dynamiclib "$repo/tools/wal-sync-macos.c" -o "$scratch/wal-sync.dylib"
fi

printf '# baseline=%s candidate_worktree_base=%s %s %s\n' "$baseline" "$(git -C "$repo" rev-parse --short HEAD)" "$(uname -smr)" "$(rustc -V)"
printf '# timing columns: type variant trial writers operations ops_per_sec p50_us p99_us\n'
printf '# sync columns: type variant writers operations wal_syncs mutations_per_sync\n'
for writers in 1 4 16; do
    for (( trial=1; trial<=trials; trial++ )); do
        order=(baseline group_commit)
        if (( trial % 2 == 0 )); then order=(group_commit baseline); fi
        for variant in "${order[@]}"; do
            bin="$scratch/target-$variant/release/examples/group_commit"
            result=$("$bin" "$scratch/$variant-$writers-$trial" "$writers" "$operations")
            printf 'timing\t%s\t%s\t%s\n' "$variant" "$trial" "$result"
        done
    done
    for variant in baseline group_commit; do
        bin="$scratch/target-$variant/release/examples/group_commit"
        path="$scratch/$variant-$writers-profile"
        if [[ "$host" == Darwin ]]; then
            DYLD_INSERT_LIBRARIES="$scratch/wal-sync.dylib" "$bin" "$path" "$writers" "$operations" >/dev/null 2>"$scratch/syncs"
            syncs=$(sed -n 's/^wal_syncs=//p' "$scratch/syncs")
        elif [[ "$host" == Linux ]] && command -v strace >/dev/null; then
            strace -f -qq -e trace=fsync -P "$path/wal.log" -o "$scratch/syncs" "$bin" "$path" "$writers" "$operations" >/dev/null
            syncs=$(awk '/=[[:space:]]*0$/ {n++} END {print n+0}' "$scratch/syncs")
        else
            printf 'sync\t%s\t%s\t%s\tNA\tNA\n' "$variant" "$writers" "$operations"
            continue
        fi
        awk -v variant="$variant" -v writers="$writers" -v ops="$operations" -v syncs="$syncs" 'BEGIN {
            if (syncs < 1 || syncs > ops || (variant == "baseline" && syncs != ops)) {
                print "unexpected WAL sync count for " variant ": " syncs > "/dev/stderr"
                exit 1
            }
            printf "sync\t%s\t%d\t%d\t%d\t%.3f\n", variant, writers, ops, syncs, ops/syncs
        }'
    done
done
