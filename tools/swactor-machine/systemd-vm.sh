#!/usr/bin/env bash
# Isolated systemd restart and enforcement gate. Usage: bash tools/swactor-machine/systemd-vm.sh
# Or pass matching WORKSPACE MEMBER_CONTRACT LAUNCHER STATIC_INIT ELFs.
# SYSTEMD_VM_DEB_DIR optionally supplies the three pinned Debian packages offline.
# The staging filesystem must permit executable mappings for dependency discovery.
# SYSTEMD_VM_DISK_DIR optionally puts only the disposable raw disks elsewhere.
# SYSTEMD_VM_CONTRACT=m04 selects the six native admission contention cases.
# SYSTEMD_VM_CONTRACT=m05 selects native identical-token replay.
# SYSTEMD_VM_CONTRACT=launch-recorder checks the optional launcher recorder and its failure path.
# SYSTEMD_VM_CONTRACT=m08 selects native Terminate during Prepare with late Ready reclamation.
# SYSTEMD_VM_CONTRACT=w05 selects the member-ledger matrix across every workspace prepare checkpoint.
# SYSTEMD_VM_CONTRACT=m08f selects the explicit pre-dispatch race (Terminate before the native prepare dispatch).
# SYSTEMD_VM_CONTRACT=m08d selects Terminate after the real launcher spawned the init but before its Ready frame.
# SYSTEMD_VM_CONTRACT=m08e selects Terminate after the trusted init Ready but before ready settlement.
# SYSTEMD_VM_CONTRACT=m08c selects the pre-spawn launch cut (no launcher child) with a late helper reclamation.
# SYSTEMD_VM_CONTRACT=m08b selects Terminate before helper spawn with the late guest reclaimed.
# SYSTEMD_VM_CONTRACT=m09 selects the busy-mount member removal failure with repeated Terminate.
# SYSTEMD_VM_CONTRACT=m09c selects the denied-cgroup-kill member removal failure with repeated Terminate.
# SYSTEMD_VM_CONTRACT=m09d selects the retained-loop member removal failure with repeated Terminate.
# SYSTEMD_VM_CONTRACT=m09e selects the immutable-pool unlink failure with repeated Terminate.
# SYSTEMD_VM_CONTRACT=m09f selects the empty-leaf cgroup removal failure with repeated Terminate.
# SYSTEMD_VM_CONTRACT=m09i denies the target's cgroup.events open after kill, before leaf removal.
# SYSTEMD_VM_CONTRACT=m09g selects a failed setup (delayed failing launcher) whose cleanup also fails (denied empty-leaf removal).
# SYSTEMD_VM_CONTRACT=m09h selects a workspace remove-seal failure (gate plus denied WAL write).
# SYSTEMD_VM_CONTRACT=d02e selects the member death after the durable Create COMMIT but before its reply.
# SYSTEMD_VM_CONTRACT=d02d selects the member death before the Create COMMIT (rolled-back Create, fresh retry).
# SYSTEMD_VM_CONTRACT=d02c selects the Create-durable-before-dispatch member death and recovery.
# SYSTEMD_VM_CONTRACT=d02 selects the native trusted-Ready/pre-Running crash cut.
# SYSTEMD_VM_CONTRACT=d03 selects the native teardown-intent/pre-COMMIT crash cut.
# SYSTEMD_VM_CONTRACT=d03c selects the committed teardown-intent with a lost reply.
# SYSTEMD_VM_CONTRACT=d03d kills after the member emptied the cgroup, before workspace removal.
# SYSTEMD_VM_CONTRACT=d03e kills at the workspace Remove loop-settled checkpoint via the gated crash owner.
# SYSTEMD_VM_CONTRACT=d03f kills at the release COMMIT after native removal but before release.
# SYSTEMD_VM_CONTRACT=d03g kills after unmount, before the workspace loop settlement.
# SYSTEMD_VM_CONTRACT=d03h kills after the workspace unlink, before the journal seal.
# SYSTEMD_VM_CONTRACT=d03i kills after the release COMMIT, before its reply.
# SYSTEMD_VM_CONTRACT=d03j pins the backing loop so Remove fails Busy and the allocation stays held.
# SYSTEMD_VM_CONTRACT=d05 selects the six native ledger WAL fault cases.
# SYSTEMD_VM_CONTRACT=d06 selects native ledger startup refusal, historical reader, and recovery.
# SYSTEMD_VM_CONTRACT=w07 selects native workspace identity replacement.
# SYSTEMD_VM_CONTRACT=d10 selects the nine-case crash matrix (local build).
# SYSTEMD_VM_CONTRACT=m12 kills/restarts the member across legal phase/setup states.
# SYSTEMD_VM_CONTRACT=d09 runs the whole-guest power-cut/reboot matrix.
# SYSTEMD_VM_CONTRACT=l11 selects malformed native init control during Exec.
# SYSTEMD_VM_CONTRACT=l11-exec-gated withholds the duplicate Ready suffix until Exec.
# SYSTEMD_VM_CONTRACT=p07-split-ready withholds the suffix until Exec and then answers with exit 7.
# SYSTEMD_VM_CONTRACT=machine-transport tests the shipped Switchboard member over Iroh.
# SYSTEMD_VM_CONTRACT=resources-browser starts the disposable browser fixture.
set -euo pipefail
umask 077

fail() { printf 'systemd VM: %s\n' "$*" >&2; exit 1; }
[[ $# == 0 || $# == 4 ]] || fail 'usage: systemd-vm.sh [WORKSPACE MEMBER_CONTRACT LAUNCHER STATIC_INIT]'
mode=${SYSTEMD_VM_CONTRACT:-member}
case $mode in
    member) ;;
    launch-recorder) ;;
    m04|m05|m08b|m08c|m08d|m08e|m08f|m09|l11|l11-exec-gated|p07-split-ready|d02c|d02d|d02e|w05|m09c|m09d|m09e|m09f|m09g|m09h|m09i|d02|d03|d03c|d03d|d03f|d03i|d03j|w07) ;;
    d05) [[ $# == 0 ]] || fail 'D05 requires building the matching test-only workspace owner' ;;
    d06) [[ $# == 0 ]] || fail 'D06 requires building the frozen older ledger reader' ;;
    d03e|d03g|d03h|m08) [[ $# == 0 ]] || fail 'D03E/D03G/D03H/M08 require building the matching test-only workspace owner' ;;
    d10) [[ $# == 0 ]] || fail 'D10 requires building the matching test-only workspace owner' ;;
    m12) [[ $# == 0 ]] || fail 'M12 requires building the matching test-only workspace owner' ;;
    m07) [[ $# == 0 ]] || fail 'M07 requires building the matching test-only workspace owner' ;;
    d09) [[ $# == 0 ]] || fail 'D09 requires building the matching test-only workspace owner and launcher witness' ;;
    machine-transport) [[ $# == 0 ]] || fail 'machine transport requires building Switchboard and its peer contract' ;;
    resources-browser) [[ $# == 0 ]] || fail 'resources browser requires building Switchboard and its fixture' ;;
    *) fail "unknown contract: $mode" ;;
esac
cut_workspace=false
case $mode in
    d03e|d03g|d03h|m08|m09h|w05|d05|d10|d09|m12|m07) cut_workspace=true ;;
esac
[[ $(uname -s) == Linux && $(uname -m) == x86_64 ]] || fail 'requires a Linux x86_64 host'
release=${SYSTEMD_VM_KERNEL_RELEASE:-$(uname -r)}
kernel=/boot/vmlinuz-$release
[[ -r $kernel ]] || fail "cannot read $kernel; set SYSTEMD_VM_KERNEL_RELEASE to a readable installed kernel"
for bin in qemu-system-x86_64 dpkg-deb mkfs.ext4 losetup setpriv bwrap cc modprobe cpio readelf ldd ldconfig timeout fallocate; do
    command -v "$bin" >/dev/null || fail "required host executable not found: $bin"
done
if [[ $mode == d09 ]]; then
    command -v python3 >/dev/null || fail 'D09 requires python3'
fi
if [[ $mode == resources-browser ]]; then
    browser_port=${SYSTEMD_VM_BROWSER_PORT:-19091}
    [[ $browser_port =~ ^[1-9][0-9]{3,4}$ ]] && ((browser_port >= 1024 && browser_port <= 65535)) ||
        fail 'SYSTEMD_VM_BROWSER_PORT must be a port from 1024 to 65535'
    command -v socat >/dev/null || fail 'resources browser requires socat'
    command -v curl >/dev/null || fail 'resources browser requires curl for independent guest inspection'
fi
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
source "$repo/tools/swactor-machine/vm-evidence.sh"
evidence_parent=$(vm_evidence_parent) || fail 'could not prepare the evidence directory'
deb_dir=${SYSTEMD_VM_DEB_DIR:-}
if [[ -n $deb_dir ]]; then
    deb_dir=$(realpath -e -- "$deb_dir")
fi
run=$(mktemp -d "${TMPDIR:-/tmp}/swactor-systemd-vm.XXXXXXXX")
run=$(realpath -- "$run")
root=$run/root
disk=$run
if [[ -n ${SYSTEMD_VM_DISK_DIR:-} ]]; then
    disk=$(mktemp -d "$(realpath -e -- "$SYSTEMD_VM_DISK_DIR")/swactor-systemd-disks.XXXXXXXX")
fi
watchdog_pid=
power_pid=
cleanup() {
    local status=$?
    trap - EXIT HUP INT TERM
    if [[ -n $power_pid ]]; then
        kill -TERM -- "$power_pid" 2>/dev/null || true
        wait "$power_pid" 2>/dev/null || true
    fi
    if [[ -n $watchdog_pid ]]; then
        tail -n 100 "$run/serial.log" >&2 || true
        kill -KILL -- "-$watchdog_pid" 2>/dev/null || kill -KILL "$watchdog_pid" 2>/dev/null || true
        wait "$watchdog_pid" 2>/dev/null || true
    fi
    rm -rf -- "$root" "$run/initramfs.cpio.gz" "$run/debs" "$run/static-target"
    if [[ $status == 0 || $mode == resources-browser ]]; then
        rm -f -- "$disk/state.raw" "$disk/pool.raw"
        if [[ $mode == resources-browser ]]; then
            rm -f -- "$disk/pool-second.raw" "$run/control.sock"
        fi
        if [[ $disk != "$run" ]]; then
            rm -f -- "$run/state.raw" "$run/pool.raw"
            if [[ $mode == resources-browser ]]; then rm -f -- "$run/pool-second.raw"; fi
            rmdir -- "$disk"
        fi
    elif [[ $disk != "$run" ]]; then
        printf 'systemd VM retained disks: %s\n' "$disk" >&2
    fi
    retain_vm_evidence "$evidence_parent" "$run" "$mode" "$kernel" "$status" || status=1
    printf 'systemd VM evidence: %s\n' "$run" >&2
    exit "$status"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
printf 'systemd VM artifacts: %s\n' "$run"

# Extract only; package maintainer scripts are never run. Pin bytes, rather
# than installing or upgrading packages on the host to find a usable PID 1.
mkdir -p "$run/debs" "$root"
package() {
    local name=$1 snapshot=$2 hash=$3 file
    if [[ -n $deb_dir ]]; then
        file=$deb_dir/$name
        [[ -r $file ]] || fail "missing $file"
    elif [[ -r /var/cache/apt/archives/$name ]]; then
        file=/var/cache/apt/archives/$name
    else
        command -v curl >/dev/null || fail "curl or SYSTEMD_VM_DEB_DIR is required for $name"
        file=$run/debs/$name
        curl -fsSL --retry 2 --connect-timeout 10 --max-time 30 -o "$file" \
            "https://snapshot.debian.org/file/$snapshot/$name" || fail "could not fetch $name; supply SYSTEMD_VM_DEB_DIR"
    fi
    printf '%s  %s\n' "$hash" "$file" | sha256sum --check >>"$run/packages.log" || fail "bad package checksum for $file"
    dpkg-deb -x "$file" "$root"
}
package systemd_262.2-1_amd64.deb 7acce79ee21e4f81898c4206e9cd1fccaec9a6aa \
    c3f639ce0771fd04556bb4baca73a0008df34def8305a3f4244b2091e3aae232
package libsystemd-shared_262.2-1_amd64.deb 5a4964a9967514773b1017396d499dcaf9add5eb \
    31a9f2532313ea2c09c1d63a5e55c56ed66df8370fc21a385cf114c72c322d7e
package busybox-static_1.38.0-3+b2_amd64.deb fed9e633ab246769d0aab931385ed0aa596a7385 \
    94e9fa763c47f0b3c0d44080e68ca16d23e4e72d74d95d7d3d51d5702b182789

if [[ $# == 4 ]]; then
    workspace=$(realpath -e -- "$1")
    contract=$(realpath -e -- "$2")
    launcher=$(realpath -e -- "$3")
    static_init=$(realpath -e -- "$4")
else
    for bin in cargo jq; do
        command -v "$bin" >/dev/null || fail "required to build the fixture: $bin"
    done
    cd -- "$repo"
    targets=(--test member_contract)
    if $cut_workspace; then targets+=(--lib); fi
    timeout --kill-after=5s 180s cargo test --locked --offline -p swactor-machine \
        --features fixture "${targets[@]}" --no-run --message-format=json-render-diagnostics >"$run/cargo.jsonl"
    artifact() {
        jq -ers --arg name "$1" --arg kind "$2" --argjson test "$3" '
            map(select(.reason == "compiler-artifact" and .target.name == $name
                       and .target.kind == [$kind] and .profile.test == $test
                       and .executable != null))
            | if length == 1 then .[0].executable else error("expected one " + $name + " ELF") end
        ' "$run/cargo.jsonl"
    }
    workspace=$(artifact swactor-machine-workspace bin false)
    launcher=$(artifact swactor-machine-launch bin false)
    contract=$(artifact member_contract test true)
    if $cut_workspace; then cut_owner=$(artifact swactor_machine lib true); fi
    if [[ $mode == d06 ]]; then
        v1_source=$repo/crates/machine/examples/ledger_v1/store.rs
        printf '%s  %s\n' '837333203827c32ede9dc6eb9d09b859e9bebd847e7767e98ef56a2619e237dc' "$v1_source" |
            sha256sum -c - || fail 'historical ledger source has changed'
        timeout --kill-after=5s 90s cargo build --locked --offline -p swactor-machine \
            --example swactor-machine-ledger-v1 --message-format=json-render-diagnostics >>"$run/cargo.jsonl"
        v1_reader=$(artifact swactor-machine-ledger-v1 example false)
    fi
    if [[ $mode == machine-transport || $mode == resources-browser ]]; then
        switchboard_targets=(--test machine)
        if [[ $mode == machine-transport ]]; then switchboard_targets+=(--lib); fi
        timeout --kill-after=5s 240s cargo test --locked --offline -p switchboard --features machine \
            "${switchboard_targets[@]}" --no-run --message-format=json-render-diagnostics >"$run/switchboard-cargo.jsonl"
        switchboard=$(jq -ers 'map(select(.reason == "compiler-artifact" and .target.name == "switchboard" and .target.kind == ["bin"] and .profile.test == false and .executable != null)) | last.executable // error("missing Switchboard ELF")' "$run/switchboard-cargo.jsonl")
        machine_contract=$(jq -ers 'map(select(.reason == "compiler-artifact" and .target.name == "machine" and .target.kind == ["test"] and .profile.test == true and .executable != null)) | last.executable // error("missing machine transport contract ELF")' "$run/switchboard-cargo.jsonl")
    fi
    # Cargo test builds can overwrite the default init path with a dynamic ELF.
    init_features=()
    if [[ $mode == m08d || $mode == m07 ]]; then init_features+=(--features fixture); fi
    timeout --kill-after=5s 180s cargo rustc --locked --offline -p swactor-machine \
        "${init_features[@]}" --target-dir "$run/static-target" --bin swactor-machine-init \
        -- -C target-feature=+crt-static
    static_init=$run/static-target/debug/swactor-machine-init
fi

mkdir -p "$root"/{dev,etc,proc,sys,tmp,state,pool,run,modules,var/tmp,usr/local/bin}
for dir in bin sbin lib lib64; do
    mkdir -p "$root/usr/$dir"
    ln -s "usr/$dir" "$root/$dir"
done
private_libs=$root/usr/lib/x86_64-linux-gnu/systemd
collect_libs() {
    local source=$1 deps lib
    deps=$(LC_ALL=C LD_LIBRARY_PATH="$private_libs" ldd "$source" 2>&1) ||
        fail "cannot resolve dependencies of $source (staging mount must permit executable mappings): $deps"
    [[ $deps != *'not found'* ]] || fail "unresolved dependency of $source: $deps"
    while IFS= read -r lib; do
        [[ $lib == "$private_libs"/* ]] || command -p install -Dm755 -- "$lib" "$root$lib"
    done < <(awk '$2 == "=>" && $3 ~ /^\// {print $3} $1 ~ /^\// {print $1}' <<<"$deps")
}
put_elf() {
    local source=$1 dest=$2 headers
    headers=$(readelf -l -- "$source")
    command -p install -Dm755 -- "$source" "$root$dest"
    if [[ $headers == *' INTERP '* ]]; then
        collect_libs "$source"
    fi
}
for bin in mkfs.ext4 losetup setpriv bwrap; do
    put_elf "$(command -v "$bin")" "/bin/$bin"
done
ln -s /bin/mkfs.ext4 "$root/usr/sbin/mke2fs"
# systemd also opens several optional libraries with dlopen, not DT_NEEDED.
for library in libacl.so.1 libapparmor.so.1 libaudit.so.1 libcap.so.2 libmount.so.1 libseccomp.so.2 libselinux.so.1; do
    path=$(ldconfig -p | awk -v name="$library" '$1 == name && $2 ~ /x86-64/ && !seen++ {print $NF}')
    if [[ -n $path ]]; then
        command -p install -Dm755 -- "$path" "$root/usr/lib/x86_64-linux-gnu/$library"
        collect_libs "$path"
    fi
done
for exe in /usr/bin/{systemctl,journalctl} /usr/lib/systemd/{systemd,systemd-executor,systemd-journald,systemd-shutdown}; do
    collect_libs "$root$exe"
done
init_source=$static_init
if [[ $mode == l11 || $mode == l11-exec-gated || $mode == p07-split-ready ]]; then
    case $mode in
        l11) init_flags=() ;;
        l11-exec-gated) init_flags=(-DEXEC_GATED=1) ;;
        p07-split-ready) init_flags=(-DSPLIT_READY_REPLY=1) ;;
    esac
    cc -static -O2 -Wall -Wextra -Werror "${init_flags[@]}" "$repo/tools/swactor-machine/exec-malformed-init.c" -o "$run/exec-malformed-init"
    command -p install -m755 -- "$static_init" "$root/bin/swactor-machine-init-real"
    init_source=$run/exec-malformed-init
fi
command -p install -m755 -- "$init_source" "$root/bin/swactor-machine-init"
for static in "$root/bin/"{swactor-machine-init,busybox}; do
    headers=$(readelf -l -- "$static")
    [[ $headers != *' INTERP '* ]] || fail "must be static: $static"
done
put_elf "$workspace" /bin/swactor-machine-workspace
ln -s /bin/swactor-machine-workspace "$root/usr/local/bin/swactor-machine-workspace"
put_elf "$contract" /bin/member_contract
cut_artifacts=()
if [[ $mode == l11 || $mode == l11-exec-gated || $mode == p07-split-ready ]]; then cut_artifacts+=("$run/exec-malformed-init"); fi
if [[ $mode == d06 ]]; then
    put_elf "$v1_reader" /bin/swactor-machine-ledger-v1
    cut_artifacts+=("$v1_reader" "$v1_source")
fi
if $cut_workspace; then
    put_elf "$cut_owner" /bin/workspace-crash-owner
    cut_artifacts+=("$cut_owner")
fi
if [[ $mode == d02 || $mode == d03 || $mode == d03c || $mode == d03d || $mode == d03e || $mode == d03f || $mode == d03g || $mode == d03h || $mode == d03i || $mode == d03j || $mode == d05 || $mode == d06 || $mode == member || $mode == d09 || $mode == m04 || $mode == m05 || $mode == m08 || $mode == m08b || $mode == m08c || $mode == m08d || $mode == m08e || $mode == m08f || $mode == m09 || $mode == d02c || $mode == d02d || $mode == d02e || $mode == m09c || $mode == m09d || $mode == m09e || $mode == m09f || $mode == m09g || $mode == m09h || $mode == m09i || $mode == w05 || $mode == w07 || $mode == m12 || $mode == m07 ]]; then
    witness_extra=
    if [[ $mode == m09g ]]; then witness_extra='-DWITNESS_FAIL_DELAY_MS=2000'; fi
    if [[ $mode == m12 ]]; then witness_extra='-DWITNESS_FAIL_ARM="m12-fail-launch"'; fi
    if [[ $mode == m07 ]]; then witness_extra='-DWITNESS_FAIL_ARM="m07-fail-launch"'; fi
    cc -static -O2 -Wall -Wextra -Werror "-DWITNESS_MODE=\"$mode\"" $witness_extra \
        "$repo/tools/swactor-machine/launch-witness.c" -o "$run/launch-witness"
    put_elf "$run/launch-witness" /bin/launch-witness
    cut_artifacts+=("$run/launch-witness")
fi
if [[ $mode == launch-recorder ]]; then
    cc -static -O2 -Wall -Wextra -Werror '-DLAUNCH_TARGET="/bin/swactor-machine-launch"' \
        '-DLAUNCH_LOG="/state/launch-recorder/starts"' \
        "$repo/tools/swactor-machine/launch-recorder.c" -o "$run/launch-recorder"
    put_elf "$run/launch-recorder" /bin/launch-recorder
    cut_artifacts+=("$run/launch-recorder")
fi
if [[ $mode == machine-transport || $mode == resources-browser ]]; then
    put_elf "$switchboard" /bin/switchboard
    put_elf "$machine_contract" /bin/machine-contract
    cut_artifacts+=("$switchboard" "$machine_contract")
fi
if [[ $mode == machine-transport ]]; then
    auth_contract=$(jq -ers 'map(select(.reason == "compiler-artifact" and .target.name == "switchboard" and .target.kind == ["lib"] and .profile.test == true and .executable != null)) | last.executable // error("missing Switchboard auth contract ELF")' "$run/switchboard-cargo.jsonl")
    put_elf "$auth_contract" /bin/switchboard-auth-contract
    cut_artifacts+=("$auth_contract")
    cc -static -O2 -Wall -Wextra -Werror "$repo/tools/swactor-machine/exec-version-init.c" -o "$run/exec-version-init"
    put_elf "$run/exec-version-init" /bin/swactor-machine-init-v2
    cut_artifacts+=("$run/exec-version-init")
elif [[ $mode == resources-browser ]]; then
    put_elf "$(command -v socat)" /bin/socat
    put_elf "$(command -v curl)" /bin/curl
    cc -static -O2 -Wall -Wextra -Werror "$repo/tools/swactor-machine/browser-fixture-proxy.c" -o "$run/browser-fixture-proxy"
    put_elf "$run/browser-fixture-proxy" /bin/browser-fixture-proxy
    cut_artifacts+=("$run/browser-fixture-proxy")
    mkdir "$root/pool-second"
    printf '%s\n' "$browser_port" >"$root/etc/swactor-browser-port"
    chmod 644 "$root/etc/swactor-browser-port"
fi
printf '%s\n' "$mode" >"$root/etc/swactor-systemd-contract"
chmod 644 "$root/etc/swactor-systemd-contract"
put_elf "$launcher" /bin/swactor-machine-launch
cc -static -pthread -O2 -Wall -Wextra -Werror "$repo/tools/swactor-machine/exec-probe.c" -o "$run/exec-probe"
put_elf "$run/exec-probe" /bin/swactor-exec-probe
for probe in limit-probe workspace-fill; do
    cc -static -pthread -O2 -Wall -Wextra -Werror "$repo/tools/swactor-machine/$probe.c" -o "$run/$probe"
    put_elf "$run/$probe" "/bin/swactor-$probe"
done
ln -s busybox "$root/bin/sh"

modules=(virtio_pci virtio_blk ext4 loop)
if [[ $mode == resources-browser ]]; then modules+=(virtio_net); fi
{
    for module in "${modules[@]}"; do
        modprobe -S "$release" --show-depends "$module" || exit 1
    done
} | awk '$1 == "insmod" && !seen[$2]++ {print $2}' >"$run/module-list"
: >"$root/modules/list"
while IFS= read -r module; do
    name=${module##*/}
    name=${name%%.ko*}.ko
    case $module in
        *.ko.xz) xz -dc -- "$module" >"$root/modules/$name" ;;
        *.ko.zst) zstd -qdc -- "$module" >"$root/modules/$name" ;;
        *.ko.gz) gzip -dc -- "$module" >"$root/modules/$name" ;;
        *.ko) cp -- "$module" "$root/modules/$name" ;;
        *) fail "unknown kernel module format: $module" ;;
    esac
    printf '/modules/%s\n' "$name" >>"$root/modules/list"
done <"$run/module-list"

cat >"$root/etc/passwd" <<'EOF'
root:x:0:0:root:/root:/bin/sh
switchboard:x:1000:1000:Switchboard:/state/fixture:/bin/sh
EOF
cat >"$root/etc/group" <<'EOF'
root:x:0:
systemd-journal:x:101:
switchboard:x:1000:
EOF
cat >"$root/etc/nsswitch.conf" <<'EOF'
passwd: files
group: files
hosts: files
EOF
cat >"$root/etc/os-release" <<'EOF'
NAME="Swactor systemd VM fixture"
ID=swactor-systemd-fixture
EOF
chmod 644 "$root/etc/"{passwd,group,nsswitch.conf,os-release}
command -p install -m644 /etc/mke2fs.conf "$root/etc/mke2fs.conf"
: >"$root/etc/machine-id"

# Boot the regular systemd manager and its standard targets, but limit
# automatic vendor jobs to journald; nothing in the image starts networking.
units=$root/etc/systemd/system
vendor=$root/usr/lib/systemd/system
rm -rf -- "$vendor"/{sysinit,sockets,timers}.target.wants
mkdir -p "$units"/{sysinit.target.wants,sockets.target.wants,switchboard-machine-member.service.d} \
    "$root/etc/systemd/system.conf.d" "$root/etc/switchboard" "$root/root"
ln -s /usr/lib/systemd/system/systemd-journald.service "$units/sysinit.target.wants/"
for socket in systemd-journald.socket systemd-journald-dev-log.socket; do
    ln -s "/usr/lib/systemd/system/$socket" "$units/sockets.target.wants/"
done
for service in switchboard-machine-workspace switchboard-machine-member; do
    command -p install -m644 -- "$repo/apps/switchboard/linux/$service.service" "$units/$service.service"
done
cat >"$units/switchboard-machine-member.service.d/fixture.conf" <<'EOF'
[Service]
ExecStart=
ExecStart=/bin/member_contract --ignored --nocapture --test-threads=1 systemd_member
Restart=no
MemoryMax=448M
Environment=SWACTOR_SYSTEMD_FIXTURE=/state/fixture
EOF
cat >"$root/etc/systemd/system.conf.d/fixture.conf" <<'EOF'
[Manager]
DefaultStandardOutput=journal+console
DefaultEnvironment=RUST_BACKTRACE=1
EOF
cat >"$units/swactor-systemd-fixture.target" <<'EOF'
[Unit]
Description=Swactor member restart fixture
Requires=swactor-systemd-controller.service
After=swactor-systemd-controller.service
EOF
cat >"$units/swactor-systemd-controller.service" <<'EOF'
[Unit]
Description=Swactor member fixture root controller

[Service]
Environment=SWACTOR_SYSTEMD_FIXTURE=/state/fixture
Type=exec
ExecStart=/bin/swactor-systemd-controller
WorkingDirectory=/
RuntimeMaxSec=245s
TimeoutStopSec=5s
EOF
if [[ $mode == resources-browser ]]; then
    mkdir "$units/swactor-systemd-controller.service.d"
    cat >"$units/swactor-systemd-controller.service.d/browser.conf" <<'EOF'
[Service]
RuntimeMaxSec=745s
EOF
    chmod 644 "$units/swactor-systemd-controller.service.d/browser.conf"
fi
cat >"$root/bin/swactor-systemd-controller" <<'EOF'
#!/bin/sh
export PATH=/bin:/usr/bin:/usr/sbin SYSTEMD_COLORS=0 SYSTEMD_PAGER=cat
member=switchboard-machine-member.service
workspace=switchboard-machine-workspace.service

run_contract() {
    echo '=== systemd VM native evidence ==='
    uname -a
    cat /proc/sys/kernel/random/boot_id /sys/fs/cgroup/cgroup.controllers
    systemctl --version || return 1
    systemctl show "$member" -p KillMode -p Delegate -p DelegateControllers -p DelegateSubgroup -p User || return 1
    printf 'Pool: '; grep -E ' /pool ' /proc/self/mountinfo || return 1
    printf 'Topology (CPU sibling groups):\n'
    for siblings in /sys/devices/system/cpu/cpu[0-9]*/topology/thread_siblings_list; do
        cat "$siblings" || return 1
    done
    /bin/bwrap --version || return 1
    case "$(cat /etc/swactor-systemd-contract)" in
        member) test_case=systemd_controller ;;
        m04) test_case=systemd_m04_controller ;;
        m05) test_case=systemd_m05_controller ;;
        launch-recorder) test_case=systemd_launch_recorder_controller ;;
        m08) test_case=systemd_m08_controller ;;
        m08b) test_case=systemd_m08b_controller ;;
        m08c) test_case=systemd_m08c_controller ;;
        m08d) test_case=systemd_m08d_controller ;;
        m08f) test_case=systemd_m08f_controller ;;
        m08e) test_case=systemd_m08e_controller ;;
        l11) test_case=systemd_l11_bad_controller ;;
        l11-exec-gated) test_case=systemd_l11_gated_controller ;;
        p07-split-ready) test_case=systemd_p07_split_ready_controller ;;
        m09) test_case=systemd_m09_controller ;;
        m09c) test_case=systemd_m09c_controller ;;
        m09d) test_case=systemd_m09d_controller ;;
        m09e) test_case=systemd_m09e_controller ;;
        m09f) test_case=systemd_m09f_controller ;;
        m09g) test_case=systemd_m09g_controller ;;
        m09h) test_case=systemd_m09h_controller ;;
        m09i) test_case=systemd_m09i_controller ;;
        d02) test_case=systemd_d02_controller ;;
        d02c) test_case=systemd_d02c_controller ;;
        d02d) test_case=systemd_d02d_controller ;;
        d02e) test_case=systemd_d02e_controller ;;
        w05) test_case=systemd_w05_controller ;;
        d03) test_case=systemd_d03_controller ;;
        d03c) test_case=systemd_d03c_controller ;;
        d03d) test_case=systemd_d03d_controller ;;
        d03e) test_case=systemd_d03e_controller ;;
        d03f) test_case=systemd_d03f_controller ;;
        d03g) test_case=systemd_d03g_controller ;;
        d03h) test_case=systemd_d03h_controller ;;
        d03i) test_case=systemd_d03i_controller ;;
        d03j) test_case=systemd_d03j_controller ;;
        d05) test_case=systemd_d05_controller ;;
        d06) test_case=systemd_d06_controller ;;
        w07) test_case=systemd_w07_controller ;;
        d10) test_case=systemd_d10_controller ;;
        m12) test_case=systemd_m12_controller ;;
        m07) test_case=systemd_m07_controller ;;
        d09)
            test_case=systemd_d09_controller
            printf 'D09 guest state: '; grep -E ' /state ' /proc/self/mountinfo || return 1
            for device in vda vdb; do
                printf 'D09 guest /dev/%s write_cache=' "$device"
                cat "/sys/block/$device/queue/write_cache" || return 1
                if [ -r "/sys/block/$device/queue/fua" ]; then
                    printf 'D09 guest /dev/%s fua=' "$device"
                    cat "/sys/block/$device/queue/fua" || return 1
                fi
            done
            ;;
        machine-transport)
            test_case=systemd_machine_transport_controller
            timeout -s KILL 20 /bin/switchboard-auth-contract --exact --nocapture \
                browser_auth::tests::expired_session_rejects_machine_requests_over_loopback_http || return 1
            ;;
        resources-browser)
            port=$(cat /etc/swactor-browser-port) || return 1
            # No default route; slirp disables guest communication with the outside.
            nic=$(ls /sys/class/net | grep -v '^lo$') || return 1
            /bin/busybox ip addr add 10.0.2.15/24 dev "$nic" &&
                /bin/busybox ip link set "$nic" up || return 1
            /bin/socat "TCP4-LISTEN:$port,bind=10.0.2.15,reuseaddr,fork,max-children=32" "EXEC:/bin/browser-fixture-proxy $port" &
            proxy=$!
            /bin/member_contract --ignored --exact --nocapture --test-threads=1 systemd_resources_browser_controller
            result=$?
            kill "$proxy" 2>/dev/null || true
            return "$result"
            ;;
        *) return 1 ;;
    esac
    /bin/member_contract --ignored --exact --nocapture --test-threads=1 "$test_case"
}
run_contract
rc=$?
if [ "$rc" -ne 0 ]; then
    systemctl --no-pager status "$member" "$workspace" || true
    journalctl --no-pager -b -u "$member" -u "$workspace" || true
fi
if [ "$(cat /etc/swactor-systemd-contract)" = resources-browser ]; then
    second=switchboard-machine-member-second.service
    second_workspace=switchboard-machine-workspace-second.service
    if [ "$rc" -ne 0 ]; then
        journalctl --no-pager -b -u "$second" -u "$second_workspace" || true
    fi
    if systemctl cat "$second" >/dev/null 2>&1; then
        systemctl stop "$second" "$second_workspace" || rc=1
    fi
    if systemctl cat swactor-fixture-operator.service >/dev/null 2>&1; then
        if [ "$rc" -ne 0 ]; then
            journalctl --no-pager -b -u swactor-fixture-operator.service || true
        fi
        systemctl stop swactor-fixture-operator.service || rc=1
    fi
    umount /pool-second || rc=1
fi
if ! systemctl stop "$member" "$workspace"; then rc=1; fi
cat /proc/self/mountinfo
loops=$(/bin/losetup --list --noheadings --output NAME,BACK-FILE) || rc=1
printf 'Final loop inventory: %s\n' "${loops:-empty}"
if [ -n "$loops" ]; then rc=1; fi
find /state /pool -maxdepth 3 -print
sync
if [ "$rc" -eq 0 ] && umount /pool && umount /state; then
    echo SWACTOR_SYSTEMD_VM_OK
else
    echo "SWACTOR_SYSTEMD_VM_FAILED controller_status=$rc"
fi
systemctl --no-block poweroff
EOF
cat >"$root/init" <<'EOF'
#!/bin/sh
export PATH=/bin:/usr/bin:/usr/sbin
umask 022
mount_early() {
    /bin/busybox mount -t devtmpfs devtmpfs /dev || return 1
    exec </dev/console >/dev/console 2>&1
    /bin/busybox --install -s /bin || return 1
    mount -t proc proc /proc && mount -t sysfs sysfs /sys || return 1
    case " $(cat /proc/cmdline) " in
        *' swactor_systemd_fixture=stage19 '*) ;;
        *) echo 'systemd fixture marker missing'; return 1 ;;
    esac
    while IFS= read -r module; do insmod "$module" || return 1; done </modules/list
    drives='a b'
    if [ "$(cat /etc/swactor-systemd-contract)" = resources-browser ]; then drives="$drives c"; fi
    for drive in $drives; do
        n=0
        until [ -b "/dev/vd$drive" ]; do
            [ "$n" -lt 5 ] || return 1
            n=$((n+1))
            sleep 1
        done
    done
    [ "$(cat /sys/block/vda/serial)" = systemd-state ] &&
    [ "$(cat /sys/block/vdb/serial)" = systemd-pool ] &&
    [ "$(cat /sys/block/vda/size)" = 131072 ] &&
    [ "$(cat /sys/block/vdb/size)" = 1572864 ] || return 1
    mount -t ext4 /dev/vda /state && mount -t ext4 /dev/vdb /pool || return 1
    if [ "$(cat /etc/swactor-systemd-contract)" = resources-browser ]; then
        [ "$(cat /sys/block/vdc/serial)" = systemd-pool-second ] &&
            mount -t ext4 /dev/vdc /pool-second || return 1
    fi
    if [ "$(cat /etc/swactor-systemd-contract)" = d09 ] && grep -qw swactor_d09_phase=recover /proc/cmdline; then
        [ -d /state/fixture ] || return 1
    else
        mkdir -m 0755 /state/fixture && chown 1000:1000 /state/fixture || return 1
        chmod 0755 /state /pool || return 1
    fi
    chmod 1777 /tmp /var/tmp || return 1
}
if mount_early; then
    exec /usr/lib/systemd/systemd
fi
echo 'SWACTOR_SYSTEMD_VM_FAILED early-init'
/bin/busybox poweroff -f
EOF
chmod 755 "$root/init" "$root/bin/swactor-systemd-controller"
chmod 644 "$units"/swactor-systemd-{fixture.target,controller.service} \
    "$units/switchboard-machine-member.service.d/fixture.conf" "$root/etc/systemd/system.conf.d/fixture.conf"
find "$root" -type d -exec chmod 755 {} +
(cd -- "$root"; find . -print0 | LC_ALL=C sort -z | cpio --owner=0:0 --null --quiet -o -H newc | gzip -1 >"$run/initramfs.cpio.gz")
fallocate -l 64M "$disk/state.raw"
fallocate -l 768M "$disk/pool.raw"
mkfs.ext4 -q -F -E nodiscard "$disk/state.raw"
mkfs.ext4 -q -F -E nodiscard -U 12345678-1234-4abc-8def-1234567890ab "$disk/pool.raw"
if [[ $disk != "$run" ]]; then
    ln -s -- "$disk/state.raw" "$disk/pool.raw" "$run/"
fi
sha256sum "$kernel" "$workspace" "$contract" "$launcher" "$root/bin/swactor-machine-init" \
    "$root/bin/busybox" "$root/bin/bwrap" "$run/exec-probe" "$run/limit-probe" "$run/workspace-fill" \
    "$units"/switchboard-machine-*.service "${cut_artifacts[@]}" \
    "$units/switchboard-machine-member.service.d/fixture.conf" "$run/initramfs.cpio.gz" >"$run/sha256sums"

if [[ $mode == d09 ]]; then
    python3 "$repo/tools/swactor-machine/d09-power-cut.py" "$run" "$disk" "$kernel" &
    power_pid=$!
    status=0
    wait "$power_pid" || status=$?
    power_pid=
    exit "$status"
fi

net=(-nic none)
extra=()
memory=768M
vm_timeout=280s
if [[ $mode == resources-browser ]]; then
    fallocate -l 768M "$disk/pool-second.raw"
    mkfs.ext4 -q -F -E nodiscard -U 22345678-1234-4abc-8def-1234567890ab "$disk/pool-second.raw"
    if [[ $disk != "$run" ]]; then ln -s -- "$disk/pool-second.raw" "$run/"; fi
    net=(-netdev "user,id=fixture,restrict=on,hostfwd=tcp:127.0.0.1:$browser_port-10.0.2.15:$browser_port,hostfwd=unix:${run//,/,,}/control.sock-10.0.2.15:1023"
        -device virtio-net-pci,netdev=fixture)
    extra=(-drive if=none,id=pool-second,file=pool-second.raw,format=raw,cache=none
        -device virtio-blk-pci,drive=pool-second,serial=systemd-pool-second)
    memory=1280M
    vm_timeout=780s
    printf 'Resources browser URL: http://127.0.0.1:%s/view/switchboard/resources\n' "$browser_port"
    printf 'Resources fixture control: %s/control.sock (wait for RESOURCES_BROWSER_READY in serial.log)\n' "$run"
fi
(
    cd -- "$run"
    exec timeout --kill-after=5s "$vm_timeout" qemu-system-x86_64 \
        -no-user-config -machine q35,accel=kvm:tcg -m "$memory" -smp 8,sockets=1,cores=8,threads=1 \
        -nodefaults -no-reboot -display none -serial stdio -monitor none "${net[@]}" \
        -kernel "$kernel" -initrd initramfs.cpio.gz \
        -append 'console=ttyS0 rdinit=/init panic=-1 loglevel=3 swactor_systemd_fixture=stage19 systemd.log_target=console systemd.unit=swactor-systemd-fixture.target' \
        -drive if=none,id=state,file=state.raw,format=raw,cache=none \
        -device virtio-blk-pci,drive=state,serial=systemd-state \
        -drive if=none,id=pool,file=pool.raw,format=raw,cache=none \
        -device virtio-blk-pci,drive=pool,serial=systemd-pool "${extra[@]}"
) </dev/null >"$run/serial.log" 2>&1 &
watchdog_pid=$!
status=0
wait "$watchdog_pid" || status=$?
watchdog_pid=
cat "$run/serial.log"
[[ $status == 0 ]] || fail "QEMU or host watchdog exited with status $status"
case $mode in
    member) marker=SWACTOR_SYSTEMD_MEMBER_OK ;;
    m04) marker=SWACTOR_M04_OK ;;
    m05) marker=SWACTOR_M05_OK ;;
    launch-recorder) marker=SWACTOR_LAUNCH_RECORDER_OK ;;
    m08) marker=SWACTOR_M08_OK ;;
    m08b) marker=SWACTOR_M08B_OK ;;
    m08c) marker=SWACTOR_M08C_OK ;;
    m08d) marker=SWACTOR_M08D_OK ;;
    m08f) marker=SWACTOR_M08F_OK ;;
    m08e) marker=SWACTOR_M08E_OK ;;
    l11|l11-exec-gated) marker=SWACTOR_L11_OK ;;
    p07-split-ready) marker=SWACTOR_P07_OK ;;
    m09) marker=SWACTOR_M09_OK ;;
    m09c) marker=SWACTOR_M09C_OK ;;
    m09d) marker=SWACTOR_M09D_OK ;;
    m09e) marker=SWACTOR_M09E_OK ;;
    m09f) marker=SWACTOR_M09F_OK ;;
    m09g) marker=SWACTOR_M09G_OK ;;
    m09h) marker=SWACTOR_M09H_OK ;;
    m09i) marker=SWACTOR_M09I_OK ;;
    d02) marker=SWACTOR_D02_OK ;;
    d02c) marker=SWACTOR_D02C_OK ;;
    d02d) marker=SWACTOR_D02D_OK ;;
    d02e) marker=SWACTOR_D02E_OK ;;
    w05) marker=SWACTOR_W05_OK ;;
    d03) marker=SWACTOR_D03_OK ;;
    d03c) marker=SWACTOR_D03C_OK ;;
    d03d) marker=SWACTOR_D03D_OK ;;
    d03e) marker=SWACTOR_D03E_OK ;;
    d03f) marker=SWACTOR_D03F_OK ;;
    d03g) marker=SWACTOR_D03G_OK ;;
    d03h) marker=SWACTOR_D03H_OK ;;
    d03i) marker=SWACTOR_D03I_OK ;;
    d03j) marker=SWACTOR_D03J_OK ;;
    d05) marker=SWACTOR_D05_OK ;;
    d06) marker=SWACTOR_D06_OK ;;
    w07) marker=SWACTOR_W07_OK ;;
    d10) marker=SWACTOR_D10_OK ;;
    m12) marker=SWACTOR_M12_OK ;;
    m07) marker=SWACTOR_M07_OK ;;
    machine-transport) marker=SWACTOR_MACHINE_TRANSPORT_OK ;;
    resources-browser) marker=SWACTOR_RESOURCES_BROWSER_OK ;;
esac
grep -qE "(^|[[:space:]])$marker[[:space:]]*$" "$run/serial.log" || fail 'member controller did not verify the scenario'
grep -qE '(^|[[:space:]])SWACTOR_SYSTEMD_VM_OK[[:space:]]*$' "$run/serial.log" || fail 'guest did not finish and tear down successfully'
cleanup
