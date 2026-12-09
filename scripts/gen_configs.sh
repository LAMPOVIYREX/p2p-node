#!/usr/bin/env bash
# Usage: gen_configs.sh <topology> [run-directory]   # star | ring | tree | multi-seed
set -euo pipefail

TOPO="${1:-star}"
N=21
BASE_PORT=9101
RUN_DIR="${2:-}"
OUT="configs/$TOPO"
STATE="./state/$TOPO"
if [[ -n "$RUN_DIR" ]]; then
    OUT="$RUN_DIR/configs"
    STATE="$RUN_DIR/state"
fi

case "$TOPO" in
    star|ring|tree|multi-seed) ;;
    *) echo "unknown topology: $TOPO (use star, ring, tree or multi-seed)" >&2; exit 1 ;;
esac

# Явный каталог запуска должен быть новым для защиты прежних конфигураций.
if [[ -n "$RUN_DIR" ]]; then
    mkdir -p "$(dirname "$RUN_DIR")"
    mkdir "$RUN_DIR"
fi
mkdir -p "$OUT"

for i in $(seq -w 1 "$N"); do
    index=$((10#$i))
    port=$((BASE_PORT + index - 1))
    peers="[]"
    if (( index > 1 )); then
        case "$TOPO" in
            star) parents=(1) ;;
            ring) parents=("$((index - 1))") ;;
            tree) parents=("$((index / 2))") ;;
            multi-seed)
                # Узлы 2 и 3 присоединяются к первому и становятся seed.
                parents=(1)
                if (( index > 3 )); then
                    parents=(1 2 3)
                fi
                ;;
        esac
        addresses=()
        for parent in "${parents[@]}"; do
            addresses+=("\"127.0.0.1:$((BASE_PORT + parent - 1))\"")
        done
        peers="[$(IFS=,; echo "${addresses[*]}")]"
    fi

    cat > "$OUT/node-$i.yaml" <<EOF
node_state_dir: $STATE/node-$i
listen_host: 127.0.0.1
listen_port: $port
bootstrap_peers: $peers
node_id_bits: 256
k_bucket_size: 4
alpha: 3
connect_timeout_ms: 3000
read_timeout_ms: 5000
ping_timeout_ms: 5000
max_frame_payload: 65536
protocol_version: 1
log_level: INFO
advertise_host: 127.0.0.1
EOF
done

echo "generated $N configs in $OUT/"
