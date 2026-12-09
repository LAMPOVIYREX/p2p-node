#!/usr/bin/env bash
# Run only as: unshare -Urn bash scripts/isolated_experiment.sh <new-output> <binary>
set -euo pipefail

out=${1:?new result directory}
binary=${2:?node executable}
mode=${3:-full}
identities=${4:-results/coursework-delivery}
if [[ "$(id -u)" != 0 || "$(readlink /proc/self/ns/net)" == "$(readlink /proc/1/ns/net)" ]]; then
    echo "An isolated network namespace owned by a mapped user namespace is required" >&2
    exit 1
fi
mkdir "$out"
out=$(realpath "$out")
ip link set lo up
ip link add cwbridge type bridge
ip link set cwbridge up
children=()
capture=
cleanup() {
    if [[ -n "$capture" ]]; then
        kill -INT "$capture" 2>/dev/null || true
        wait "$capture" || true
    fi
    if (( ${#children[@]} )); then
        kill "${children[@]}" 2>/dev/null || true
        wait "${children[@]}" 2>/dev/null || true
    fi
    ip link del cwbridge 2>/dev/null || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
for group in 0 1; do
    unshare -n sleep infinity &
    pid=$!
    children+=("$pid")
    for attempt in {1..100}; do
        current=$(readlink "/proc/$pid/ns/net" || true)
        if [[ -n "$current" && "$current" != "$(readlink /proc/self/ns/net)" ]]; then
            break
        fi
        sleep 0.02
    done
    ip link add "cw$group" type veth peer name peer0 netns "$pid"
    ip link set "cw$group" master cwbridge
    ip link set "cw$group" up
    nsenter -t "$pid" -n ip link set lo up
    nsenter -t "$pid" -n ip link set peer0 up
    for index in $(seq "$((group*10+1))" "$((10+group*11))"); do
        nsenter -t "$pid" -n ip addr add "10.70.0.$index/24" dev peer0
    done
done

if [[ "$mode" != full ]]; then
    case "$mode" in
        baseline) options=() ;;
        delay) options=(delay 5ms) ;;
        loss) options=(loss 0.5%) ;;
        combined) options=(delay 5ms loss 0.5%) ;;
        *) echo "Unknown scenario: $mode" >&2; exit 2 ;;
    esac
    if (( ${#options[@]} )); then
        tc qdisc add dev cw0 root netem "${options[@]}"
    fi
    tc -s qdisc show dev cw0 > "$out/qdisc-before.txt"
    status=0
    python3 scripts/experiment.py "$out/$mode" --binary "$binary" --repeats 5 --topologies star         --namespaces "${children[@]}" --underlay "$mode" --identity-source "$identities" || status=$?
    tc -s qdisc show dev cw0 > "$out/qdisc-after.txt"
    echo "$status" > "$out/series.exit"
    exit "$status"
fi

tcpdump -Z root -i cw0 -U -s 0 -w "$out/control.pcap" 'tcp portrange 9101-9121' > "$out/tcpdump.log" 2>&1 &
capture=$!
for attempt in {1..100}; do
    [[ -s "$out/control.pcap" ]] && break
    kill -0 "$capture"
    sleep 0.02
done
run() {
    python3 scripts/experiment.py "$out/$1" --binary "$binary" --repeats 1 --topologies star \
        --namespaces "${children[@]}" --underlay "$1" "${@:2}"
}
status=0
run unrestricted || status=$?
echo "$status" > "$out/unrestricted.exit"
kill -INT "$capture"
wait "$capture"
capture=
tcpdump -Z root -nn -r "$out/control.pcap" > "$out/pcap-packets.txt" 2> "$out/pcap-read.log"
test -s "$out/pcap-packets.txt"
python3 scripts/check_capture.py "$out"

# Drop all IPv4 traffic between this pair, independently of port or protocol.
nft add table bridge coursework
nft 'add chain bridge coursework forward { type filter hook forward priority 0; policy accept; }'
nft add rule bridge coursework forward ip saddr 10.70.0.10 ip daddr 10.70.0.11 counter drop
nft add rule bridge coursework forward ip saddr 10.70.0.11 ip daddr 10.70.0.10 counter drop
nsenter -t "${children[0]}" -n ping -I 10.70.0.10 -c 1 -W 1 10.70.0.12 > "$out/allowed.txt"
if nsenter -t "${children[0]}" -n ping -I 10.70.0.10 -c 1 -W 1 10.70.0.11 > "$out/denied.txt"; then
    echo "Restricted IP pair was reachable" >&2
    exit 1
fi
status=0
run restricted --identity-source "$out/unrestricted" || status=$?
echo "$status" > "$out/restricted.exit"
nft list table bridge coursework > "$out/restricted.nft"
nft delete table bridge coursework

tc qdisc add dev cw0 root netem delay 5ms loss 0.5%
tc -s qdisc show dev cw0 > "$out/netem-before.txt"
status=0
run netem --identity-source "$out/unrestricted" || status=$?
echo "$status" > "$out/netem.exit"
tc -s qdisc show dev cw0 > "$out/netem-after.txt"
tc qdisc del dev cw0 root
