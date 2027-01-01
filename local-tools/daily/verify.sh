#!/bin/bash
# Trusted account and directories; the only client input is a job ID.
umask 077
export LC_ALL=C PATH="$HOME/.cargo/bin:/usr/bin:/bin"
export RUST_TEST_THREADS=2 CARGO_TARGET_DIR="$HOME/cache/native1133-ax01"
root=$HOME/work/native1133
tree=$HOME/work/native1133-ax01
manifest=$root/files.sha256
results=$root/results
id=
host=unknown
SECONDS=0
exec 2>/dev/null

# All fields are restricted to JSON-safe ASCII before reaching this point.
json() {
    printf '{"id":"%s","host":"%s","state":"%s","reason":"%s","seconds":%d}\n' \
        "$id" "$host" "$1" "$2" "$3"
}
reply() {
    trap '' HUP INT TERM
    json "$1" "$2" "${3:-$SECONDS}"
    exit 0
}
queued() { reply queued "$1"; }
trap 'queued interrupted' HUP INT TERM
if name=$(hostname) && [[ $name =~ ^[a-zA-Z0-9_.-]+$ ]]; then
    host=$name
fi
[[ $# == 1 && $1 =~ ^[a-zA-Z0-9-]{1,48}$ ]] || queued invalid-id
id=$1
allow=$root/allow/$id
marker=$results/$id.started
result=$results/$id.json

# Accept a bare digest or a single newline-terminated digest, no other bytes.
approved() {
    [[ -f $allow && ! -L $allow ]] || return 1
    local sum size
    size=$(stat -c %s -- "$allow") || return 1
    [[ $size == 64 || $size == 65 ]] || return 1
    sum=$(sha256sum < "$manifest") || return 1
    sum=${sum%% *}
    [[ $sum =~ ^[0-9a-f]{64}$ && $sum == "${pinned:-$sum}" ]] || return 1
    pinned=$sum
    if [[ $size == 65 ]]; then
        printf '%s\n' "$sum" | cmp -s "$allow" -
    else
        printf '%s' "$sum" | cmp -s "$allow" -
    fi
}
check_tree() {
    sha256sum -c -- "$manifest" && approved
}

mkdir -p -- "$results" || queued capacity
{ exec 9>>"$results/.lock"; } || queued capacity
flock -n 9 || queued busy
[[ -f $allow && ! -L $allow ]] || queued unapproved
pinned=
[[ -f $manifest && -r $manifest ]] && approved || queued hash

# Only replay complete, locally generated records. Never echo file contents.
if [[ -e $result || -L $result ]]; then
    pattern='^\{"id":"([a-zA-Z0-9-]+)","host":"[a-zA-Z0-9_.-]+","state":"(passed|failed|queued)","reason":"([a-z0-9-]+)","seconds":(0|[1-9][0-9]{0,17})\}$'
    [[ -f $result && ! -L $result ]] && IFS= read -r record < "$result" &&
        [[ $record =~ $pattern && ${BASH_REMATCH[1]} == "$id" ]] || queued interrupted
    reply "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}" "${BASH_REMATCH[4]}"
fi
[[ ! -e $marker && ! -L $marker ]] || queued interrupted
cd -- "$tree" || queued hash
mkdir -p -- "$CARGO_TARGET_DIR" || queued capacity
log=$results/$id.log
{ exec 8>>"$log"; } || queued capacity
check_tree >&8 2>&1 || queued hash

# Commit the claim before starting anything. Never remove it, even on signals.
mkdir -- "$marker" || queued capacity
sync -f "$results" || queued capacity
interrupted() {
    trap '' HUP INT TERM
    check_tree >&8 2>&1
    queued interrupted
}
trap interrupted HUP INT TERM
state=passed
reason=ok
for step in check clippy test; do
    if systemd-run --user --scope -q -p CPUQuota=200% -p MemoryMax=4G -p TasksMax=128 \
        nice -n 10 cargo "$step" --locked --offline -j2 -p axon-core \
        </dev/null >&8 2>&1; then
        continue
    else
        rc=$?
    fi
    if [[ $rc == 101 ]]; then
        state=failed
        reason=$step
    elif (( rc == 129 || rc == 130 || rc == 143 )); then
        state=queued
        reason=interrupted
    else
        state=queued
        reason=capacity
    fi
    break
done
if ! check_tree >&8 2>&1; then
    state=queued
    reason=hash
fi
trap 'queued interrupted' HUP INT TERM
elapsed=$SECONDS
# Same filesystem: a reader sees either the claim alone or a complete result.
tmp=$marker/result.tmp
json "$state" "$reason" "$elapsed" > "$tmp" && sync -f "$tmp" &&
    mv -T -- "$tmp" "$result" && sync -f "$results" || queued capacity
reply "$state" "$reason" "$elapsed"
