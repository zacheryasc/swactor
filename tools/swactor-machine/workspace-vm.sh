#!/usr/bin/env bash
# Native workspace gate. Run without privileges: bash tools/swactor-machine/workspace-vm.sh
# Optionally pass matching workspace, workspace contract, instrumented owner,
# store contract, launcher, static init, observer, and launch contract ELFs.
# For launch/all, a supplied linux_contract must be built with fixture-output.
# WORKSPACE_VM_CONTRACT=launch runs just the native launch/Exec contract (P07).
# WORKSPACE_VM_CONTRACT=store runs the nonprivileged SQLite suite in isolation.
# WORKSPACE_VM_CONTRACT=p06 exercises the default native Service Exec ceiling.
# WORKSPACE_VM_DISK_DIR selects backing for the disposable raw disks, not staging.
set -euo pipefail
umask 077

fail() { printf 'workspace VM: %s\n' "$*" >&2; exit 1; }
[[ $# == 0 || $# == 8 ]] || fail 'usage: workspace-vm.sh [DAEMON CONTRACT CRASH_OWNER STORE_CONTRACT LAUNCHER INIT OBSERVER LINUX_CONTRACT]'
mode=${WORKSPACE_VM_CONTRACT:-all}
pool_mib=384
case $mode in
    all) watchdog=200s ;;
    launch) watchdog=75s ;;
    store) watchdog=630s ;;
    p06) watchdog=120s; pool_mib=1536 ;;
    *) fail "unknown contract: $mode" ;;
esac
store_filter=${WORKSPACE_VM_STORE_FILTER:-}
if [[ -n $store_filter ]]; then
    [[ $mode == store && $store_filter =~ ^[a-z0-9_]+(::[a-z0-9_]+)*$ ]] ||
        fail 'store filter requires store mode and an exact Rust test name'
fi
if [[ $mode == p06 && ! -w /dev/kvm ]]; then
    fail 'P06 requires accessible local KVM; no TCG fallback'
fi
[[ $(uname -s) == Linux && $(uname -m) == x86_64 ]] || fail 'requires a Linux x86_64 host'
release=${WORKSPACE_VM_KERNEL_RELEASE:-$(uname -r)}
kernel=/boot/vmlinuz-$release
[[ -r $kernel ]] || fail "cannot read $kernel; set WORKSPACE_VM_KERNEL_RELEASE to a readable installed kernel"
for bin in qemu-system-x86_64 busybox mkfs.ext4 losetup setpriv bwrap cc modprobe cpio readelf ldd timeout fallocate; do
    command -v "$bin" >/dev/null || fail "required host executable not found: $bin"
done
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
source "$repo/tools/swactor-machine/vm-evidence.sh"
evidence_parent=$(vm_evidence_parent) || fail 'could not prepare the evidence directory'

disk_dir=${WORKSPACE_VM_DISK_DIR:-}
if [[ -z $disk_dir && ( $mode == launch || $mode == all ) ]]; then
    # The native launch contract times durable replies on guest ext4. Keep
    # host storage latency out of that measurement; this is not the D09 lane.
    [[ $(stat -f -c %T /dev/shm) == tmpfs ]] || fail 'BLOCKED: launch timing requires /dev/shm tmpfs'
    free_kib=$(df -Pk /dev/shm | awk 'NR == 2 { print $4 }')
    [[ ${free_kib:-0} -ge $(((64 + pool_mib) * 1024)) ]] ||
        fail 'BLOCKED: insufficient /dev/shm space for workspace VM disks'
    disk_dir=/dev/shm
fi

run=$(mktemp -d "${TMPDIR:-/tmp}/swactor-workspace-vm.XXXXXXXX")
run=$(realpath -- "$run")
root=$run/root
disk=$run
watchdog_pid=
static_target=
cleanup() {
    local status=$?
    trap - EXIT HUP INT TERM
    if [[ -n $watchdog_pid ]]; then
        printf 'workspace VM interrupted; serial tail before emergency teardown:\n' >&2
        tail -n 100 "$run/serial.log" >&2 || true
        # GNU timeout and its VM occupy their own process group. The PID
        # fallback covers interruption before timeout establishes that group.
        kill -KILL -- "-$watchdog_pid" 2>/dev/null || kill -KILL "$watchdog_pid" 2>/dev/null || true
        wait "$watchdog_pid" 2>/dev/null || true
    fi
    rm -rf -- "$root" "$run/initramfs.cpio.gz"
    if [[ -n $static_target ]]; then rm -rf -- "$static_target"; fi
    if [[ $status == 0 ]]; then
        rm -f -- "$disk/state.raw" "$disk/pool.raw"
        if [[ $disk != "$run" ]]; then rmdir -- "$disk"; fi
    elif [[ $disk != "$run" ]]; then
        printf 'workspace VM retained disks: %s\n' "$disk" >&2
    fi
    retain_vm_evidence "$evidence_parent" "$run" "$mode" "$kernel" "$status" "$store_filter" || status=1
    printf 'workspace VM evidence: %s\n' "$run" >&2
    exit "$status"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
printf 'workspace VM artifacts: %s\n' "$run"
if [[ -n $disk_dir ]]; then
    disk_dir=$(realpath -e -- "$disk_dir")
    scratch_disks=$(mktemp -d -- "$disk_dir/swactor-workspace-disks.XXXXXXXX")
    disk=$scratch_disks
fi

if [[ $# == 8 ]]; then
    daemon=$(realpath -e -- "$1")
    contract=$(realpath -e -- "$2")
    crash_owner=$(realpath -e -- "$3")
    store_contract=$(realpath -e -- "$4")
    launcher=$(realpath -e -- "$5")
    machine_init=$(realpath -e -- "$6")
    observer=$(realpath -e -- "$7")
    linux_contract=$(realpath -e -- "$8")
else
    command -v cargo >/dev/null || fail 'cargo is required to build the fixture binaries'
    command -v jq >/dev/null || fail 'jq is required to select the Cargo artifacts'
    cd -- "$repo"
    features=()
    case $mode in
        store) features=(--features fixture) ;;
        all|launch) features=(--features fixture-output) ;;
    esac
    timeout --kill-after=5s 180s cargo test --locked --offline -p swactor-machine \
        "${features[@]}" \
        --lib --test workspace_contract --test store_contract --test linux_contract --no-run \
        --message-format=json-render-diagnostics >"$run/cargo.jsonl"
    artifact() {
        jq -ers --arg name "$1" --arg kind "$2" --argjson test "$3" '
            map(select(.reason == "compiler-artifact" and .target.name == $name
                       and .target.kind == [$kind] and .profile.test == $test
                       and .executable != null))
            | if length == 1 then .[0].executable else error("expected one " + $name + " ELF") end
        ' "$run/cargo.jsonl"
    }
    daemon=$(artifact swactor-machine-workspace bin false)
    contract=$(artifact workspace_contract test true)
    crash_owner=$(artifact swactor_machine lib true)
    store_contract=$(artifact store_contract test true)
    launcher=$(artifact swactor-machine-launch bin false)
    linux_contract=$(artifact linux_contract test true)
    # Build beside Cargo's launcher, not in a possibly noexec VM staging dir.
    # A private target keeps concurrent Cargo tests from replacing these ELFs.
    static_target=$(mktemp -d -- "$(dirname -- "$launcher")/swactor-static.XXXXXXXX")
    timeout --kill-after=5s 180s cargo rustc --locked --offline -p swactor-machine \
        --target-dir "$static_target" --bin swactor-machine-init \
        -- -C target-feature=+crt-static
    timeout --kill-after=5s 180s cargo rustc --locked --offline -p swactor-machine \
        --target-dir "$static_target" --example swactor-machine-observe-init \
        -- -C target-feature=+crt-static
    machine_init=$static_target/debug/swactor-machine-init
    observer=$static_target/debug/examples/swactor-machine-observe-init
fi

mkdir -p "$root"/{bin,dev,etc,proc,sys,tmp,state,pool,run,modules}
put_elf() {
    local source=$1 dest=$2 headers deps library
    command -p install -Dm755 -- "$source" "$root$dest"
    # The guest uses the selected binaries and their real userspace loader/libs,
    # not a host directory share. Static binaries need no dependencies copied.
    headers=$(readelf -l -- "$source")
    if [[ $headers == *' INTERP '* ]]; then
        deps=$(LC_ALL=C ldd "$source")
        [[ $deps != *'not found'* ]] || fail "unresolved ELF dependency of $source: $deps"
        while IFS= read -r library; do
            command -p install -Dm755 -- "$library" "$root$library"
        done < <(awk '$2 == "=>" && $3 ~ /^\// {print $3} $1 ~ /^\// {print $1}' <<<"$deps")
    fi
}
for bin in busybox mkfs.ext4 losetup setpriv bwrap; do
    put_elf "$(command -v "$bin")" "/bin/$bin"
done
put_elf "$(command -v mkfs.ext4)" /usr/sbin/mke2fs
put_elf "$daemon" /bin/swactor-machine-workspace
put_elf "$contract" /bin/workspace_contract
put_elf "$crash_owner" /bin/workspace-crash-owner
put_elf "$store_contract" /bin/store_contract
put_elf "$launcher" /bin/swactor-machine-launch
put_elf "$linux_contract" /bin/linux_contract
command -p install -m755 -- "$machine_init" "$root/bin/swactor-machine-init"
command -p install -m755 -- "$observer" "$root/bin/swactor-machine-observe-init"
for static in "$root/bin/"swactor-machine-{init,observe-init}; do
    headers=$(readelf -l -- "$static")
    [[ $headers != *' INTERP '* ]] || fail "init must be static: $static"
done
cc -static -O2 -Wall -Wextra -Werror "$repo/tools/swactor-machine/sandbox-ready.c" -o "$run/sandbox-ready"
put_elf "$run/sandbox-ready" /bin/sandbox-ready
cc -static -pthread -O2 -Wall -Wextra -Werror "$repo/tools/swactor-machine/exec-probe.c" -o "$run/exec-probe"
put_elf "$run/exec-probe" /bin/swactor-exec-probe
ln -s busybox "$root/bin/sh"

{
    for module in virtio_pci virtio_blk ext4 loop; do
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

cat >"$root/etc/mke2fs.conf" <<'EOF'
[defaults]
    base_features = sparse_super,large_file,filetype,resize_inode,dir_index,ext_attr
    blocksize = 4096
    inode_size = 256
[fs_types]
    ext4 = {
        features = has_journal,extent,huge_file,flex_bg,metadata_csum,64bit,dir_nlink,extra_isize
    }
EOF
if [[ $mode == store ]]; then
    printf '%s\n' "$store_filter" >"$root/etc/swactor-store-filter"
    chmod 644 "$root/etc/swactor-store-filter"
fi
cat >"$root/init" <<'EOF'
#!/bin/sh
export PATH=/bin HOME=/root TMPDIR=/tmp RUST_BACKTRACE=1
umask 022
/bin/busybox --install -s /bin || exit 1
mount -t devtmpfs devtmpfs /dev || exit 1
exec </dev/console >/dev/console 2>&1

record_evidence() {
    echo '=== workspace VM native evidence before teardown ==='
    cat /proc/self/mountinfo
    ls -l /dev/vd* /dev/loop*
    loops=$(/bin/losetup --list --noheadings --output NAME,BACK-FILE) || return 1
    printf 'Final loop inventory: %s\n' "${loops:-empty}"
    [ -z "$loops" ] || return 1
    find /state /pool -maxdepth 4 -print
}

fixture() {
    mount -t proc proc /proc && mount -t sysfs sysfs /sys || return 1
    case " $(cat /proc/cmdline) " in
        *' swactor_workspace_fixture=stage10 '*) ;;
        *) echo 'workspace fixture marker missing'; return 1 ;;
    esac
    while IFS= read -r module; do insmod "$module" || return 1; done </modules/list
    for drive in a b; do
        n=0
        until [ -b "/dev/vd$drive" ]; do
            [ "$n" -lt 5 ] || return 1
            n=$((n+1))
            sleep 1
        done
    done
    pool_sectors=786432
    if grep -qw swactor_workspace_contract=p06 /proc/cmdline; then pool_sectors=3145728; fi
    [ "$(cat /sys/block/vda/serial)" = workspace-state ] &&
    [ "$(cat /sys/block/vdb/serial)" = workspace-pool ] &&
    [ "$(cat /sys/block/vda/size)" = 131072 ] &&
    [ "$(cat /sys/block/vdb/size)" = "$pool_sectors" ] || return 1
    mkfs.ext4 -q -F -E nodiscard /dev/vda &&
    mkfs.ext4 -q -F -E nodiscard -U 12345678-1234-4abc-8def-1234567890ab /dev/vdb &&
    mount -t ext4 /dev/vda /state && mount -t ext4 /dev/vdb /pool &&
    chmod 0755 /state /pool && chmod 1777 /tmp || return 1
    uname -a
    cat /proc/sys/kernel/random/boot_id
    grep -E ' /(state|pool) ' /proc/self/mountinfo
    mount -t cgroup2 none /sys/fs/cgroup || return 1
    mount -t tmpfs -o mode=0755,nosuid,nodev,size=4M tmpfs /run || return 1
    /bin/bwrap --version
    if grep -qw swactor_workspace_contract=store /proc/cmdline; then
        mkdir -m 0700 /state/store-tests && chown 1000:1000 /state/store-tests || return 1
        set --
        filter=$(cat /etc/swactor-store-filter)
        if [ -n "$filter" ]; then set -- --exact "$filter"; fi
        HOME=/state/store-tests TMPDIR=/state/store-tests timeout -s KILL 600 \
            /bin/setpriv --reuid=1000 --regid=1000 --clear-groups /bin/store_contract \
            --test-threads=1 --nocapture --color never "$@"
        return $?
    fi
    if grep -qw swactor_workspace_contract=p06 /proc/cmdline; then
        timeout -s KILL 90 /bin/linux_contract --ignored --test-threads=1 --nocapture \
            --color never --exact exec_flow::p06::p06_vm_direct_service
        return $?
    fi
    if ! grep -qw swactor_workspace_contract=launch /proc/cmdline; then
        TMPDIR=/state timeout -s KILL 25 /bin/store_contract \
            --test-threads=1 --nocapture --color never m07_l11_refresh_orders_probes_without_changing_held_allocations || return 1
        TMPDIR=/state timeout -s KILL 25 /bin/store_contract \
            --test-threads=1 --nocapture --color never m11_ || return 1
    fi
    timeout -s KILL 50 /bin/linux_contract \
        --ignored --test-threads=1 --nocapture --color never launch_vm_ || return 1
    if grep -qw swactor_workspace_contract=launch /proc/cmdline; then
        return 0
    fi
    timeout -s KILL 155 /bin/workspace_contract \
        --ignored --test-threads=1 --nocapture --color never workspace_vm_
}

fixture
rc=$?
record_evidence || rc=1
sync
if [ "$rc" -eq 0 ] && umount /run && umount /sys/fs/cgroup && umount /pool && umount /state; then
    echo SWACTOR_WORKSPACE_VM_OK
else
    echo "SWACTOR_WORKSPACE_VM_FAILED controller_status=$rc"
fi
poweroff -f
EOF
chmod 755 "$root/init"
find "$root" -type d -exec chmod 755 {} +
(cd -- "$root"; find . -print0 | LC_ALL=C sort -z | cpio --owner=0:0 --null --quiet -o -H newc | gzip -1 >"$run/initramfs.cpio.gz")
fallocate -l 64M "$disk/state.raw"
fallocate -l "${pool_mib}M" "$disk/pool.raw"
printf 'Workspace VM disks: %s (%s), virtio raw cache=none\n' \
    "$disk" "$(stat -f -c %T -- "$disk")" >"$run/serial.log"
sha256sum "$kernel" "$daemon" "$contract" "$crash_owner" "$store_contract" \
    "$root/bin/bwrap" "$run/sandbox-ready" "$run/exec-probe" \
    "$launcher" "$root/bin/"swactor-machine-{init,observe-init} "$linux_contract" \
    "$run/initramfs.cpio.gz" >"$run/sha256sums"

if [[ $mode == p06 ]]; then
    hardware=(-machine q35,accel=kvm -cpu host -m 1536M -smp 17,sockets=1,cores=17,threads=1)
else
    hardware=(-machine q35,accel=kvm:tcg -cpu Nehalem -m 512M -smp 4,sockets=2,cores=1,threads=2
        -object memory-backend-ram,id=mem0,size=256M -object memory-backend-ram,id=mem1,size=256M
        -numa node,nodeid=0,cpus=0-1,memdev=mem0 -numa node,nodeid=1,cpus=2-3,memdev=mem1)
fi
(
    cd -- "$disk"
    exec timeout --kill-after=5s "$watchdog" qemu-system-x86_64 \
        -no-user-config "${hardware[@]}" \
        -nodefaults -no-reboot -display none -serial stdio -monitor none -nic none \
        -kernel "$kernel" -initrd "$run/initramfs.cpio.gz" \
        -append "console=ttyS0 rdinit=/init panic=-1 loglevel=3 swactor_workspace_fixture=stage10 swactor_workspace_contract=$mode" \
        -drive if=none,id=state,file=state.raw,format=raw,cache=none \
        -device virtio-blk-pci,drive=state,serial=workspace-state \
        -drive if=none,id=pool,file=pool.raw,format=raw,cache=none \
        -device virtio-blk-pci,drive=pool,serial=workspace-pool
) </dev/null >>"$run/serial.log" 2>&1 &
watchdog_pid=$!
status=0
wait "$watchdog_pid" || status=$?
watchdog_pid=
cat "$run/serial.log"
[[ $status == 0 ]] || fail "QEMU or host watchdog exited with status $status"
grep -q '^SWACTOR_WORKSPACE_VM_OK[[:space:]]*$' "$run/serial.log" || fail 'guest did not finish and tear down successfully'
if [[ $mode == store ]]; then
    grep -Eq '^test result: ok\. [1-9][0-9]* passed; 0 failed;' "$run/serial.log" ||
        fail 'no SQLite contract cases passed'
    cleanup
fi
if [[ $mode == p06 ]]; then
    grep -q '^P06_NATIVE_SERVICE_OK:' "$run/serial.log" || fail 'guest did not finish the direct Service ceiling contract'
    cleanup
fi
if [[ $mode == all ]]; then
    grep -q '^test result: ok\. 18 passed; 0 failed; 0 ignored;' "$run/serial.log" || fail 'guest did not pass all eighteen workspace contract cases'
    grep -q '^test result: ok\. 1 passed; 0 failed; 0 ignored;' "$run/serial.log" || fail 'guest did not pass the ordered refresh store case'
fi
grep -q 'M02 selected disjoint whole cores across both effective NUMA nodes' "$run/serial.log" ||
    fail 'guest did not verify multi-NUMA placement'
grep -q 'L02 failed enforcement left workspace with no first-entry marker' "$run/serial.log" || fail 'guest did not finish the enforced launch contract'
grep -q 'L11 lost init left in-flight Exec unknown' "$run/serial.log" || fail 'guest did not finish the Exec ownership contract'
for case in L06 L07/L09 L08 L10; do
    grep -q "Stage17 $case" "$run/serial.log" || fail "guest did not finish stage 17 $case"
done
grep -q 'L08 process ring measured through byte-exact resume and final terminal' "$run/serial.log" ||
    fail 'guest did not measure the process ring during the L08 slow-reader case'
for case in L09 W06 M08 M09 M10 D03; do
    grep -q "Stage18 $case" "$run/serial.log" || fail "guest did not finish stage 18 $case"
done
cleanup
