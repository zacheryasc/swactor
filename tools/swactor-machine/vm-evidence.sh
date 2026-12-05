# Shared by the disposable VM launchers. Never publish fixture disks, keys,
# assembly files, sockets, or binaries; keep only the observations and hashes.
vm_evidence_parent() {
    [[ -n ${SWACTOR_MACHINE_EVIDENCE_DIR:-} ]] || return 0
    mkdir -p -- "$SWACTOR_MACHINE_EVIDENCE_DIR" && realpath -e -- "$SWACTOR_MACHINE_EVIDENCE_DIR"
}

retain_vm_evidence() (
    local parent=$1 run=$2 mode=$3 kernel=$4 status=$5 filter=${6:-}
    [[ -n $parent ]] || return 0
    local dest=$parent/${run##*/} stage file required d09_files
    stage=$(mktemp -d -- "$parent/.${run##*/}.XXXXXXXX") || return
    trap 'rm -rf -- "$stage"' EXIT
    local -a files=()
    for file in serial.log sha256sums module-list packages.log cargo.jsonl switchboard-cargo.jsonl \
        d09/host.jsonl "$run"/d09/*.serial.log "$run"/d09/*.qemu.log; do
        file=${file#"$run/"}
        if [[ -f $run/$file && ! -L $run/$file ]]; then files+=("$file"); fi
    done
    if ((${#files[@]})); then
        (cd -- "$run" && cp --parents -- "${files[@]}" "$stage") || return
    fi
    if [[ $status == 0 ]]; then
        required=sha256sums
        if [[ $mode == d09 ]]; then
            d09_files=$(python3 "$(dirname -- "${BASH_SOURCE[0]}")/d09-power-cut.py" --evidence-files) || return
            required+=$'\n'$d09_files
        else
            required+=$'\n'serial.log
        fi
        while IFS= read -r file; do
            # QEMU stderr is allowed to be empty, but still belongs to its boot.
            if [[ ! -f $stage/$file || ( $file != *.qemu.log && ! -s $stage/$file ) ]]; then
                printf 'Missing required successful-run evidence (%s): %s\n' "$mode" "$file" >&2
                return 1
            fi
        done <<<"$required"
    fi
    printf 'mode=%q\nkernel=%q\nfilter=%q\nexit_status=%s\n' "$mode" "$kernel" "$filter" "$status" >"$stage/run.txt" || return
    (cd -- "$stage" && sha256sum -- run.txt "${files[@]}" >SHA256SUMS) || return
    # Same-directory rename exposes the receipt and its checksums together.
    mv -Tn -- "$stage" "$dest" || return
    if [[ -e $stage ]]; then
        printf 'VM evidence destination already exists: %s\n' "$dest" >&2
        return 1
    fi
    printf 'Retained VM evidence: %s\n' "$dest" >&2
)
