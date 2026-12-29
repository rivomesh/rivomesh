# Sourced only inside the temporary Db2 instance. Never remove an active log.
archive_boundary() {
    local directory=$1 baseline=$2
    find "$directory" -type f -name 'S*.LOG' -size +0c -exec basename {} \; | LC_ALL=C sort -u > "$baseline"
}

capture_segment() {
    local previous=$1 current=$2
    local segment
    segment=$(LC_ALL=C comm -13 "$previous" "$current") || return 1
    [[ "$segment" =~ ^S[0-9]{7}\.LOG$ ]] || return 1
    printf '%s\n' "$segment"
}

archive_only() {
    local segment=$1 active=$2 archive=$3
    [[ "$segment" =~ ^S[0-9]{7}\.LOG$ && -d "$active" && -r "$active" && -d "$archive" ]] || return 1
    [[ -n $(find "$active" -type f -name 'S*.LOG' -print -quit) ]] || return 1
    local existing
    existing=$(find "$active" -name "$segment" -print -quit) || return 1
    [[ -z "$existing" ]] || return 1
    [[ -n $(find "$archive" -type f -name "$segment" -size +0c -print -quit) ]]
}
