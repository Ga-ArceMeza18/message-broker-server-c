#!/bin/bash
# mbbench_kabre.slurm - Batería de métricas de mbbench en Kabré, con un broker por nodo

#SBATCH --job-name=mbbench
#SBATCH --partition=kura-wide
#SBATCH --nodes=3
#SBATCH --ntasks-per-node=2
#SBATCH --time=00:40:00
#SBATCH --output=metrics/kabre/mbbench_%j.out

set -u

module load gcc/13.4.0
module load openmpi/4.1.6-pmi2

cd "$SLURM_SUBMIT_DIR"

PORT=9000
ENV_LABEL=kabre
CSV_DIR=metrics/kabre/csv
COMMON="--messages 100 --size 128 --repeat 5 --env $ENV_LABEL"

DATA_ROOT=/tmp/${USER}_mb_${SLURM_JOB_ID}

mapfile -t NODES < <(scontrol show hostnames "$SLURM_JOB_NODELIST")
mkdir -p "$CSV_DIR"

echo "Nodos: ${NODES[*]}"
make -s all || exit 1

CLUSTER_PID=0
BROKERS=""
RANK0_HOST="${NODES[0]}"

start_cluster() {
    local n=$1
    local nodes=$(( n < ${#NODES[@]} ? n : ${#NODES[@]} ))
    local srun_opts=(--mpi=pmi2 -N "$nodes" -n "$n" -m cyclic)
    local mapping
    mapping=$(srun "${srun_opts[@]}" bash -c 'echo "$SLURM_PROCID $(hostname)"' | sort -n)
    echo "Distribución de $n brokers (rank nodo):"
    echo "$mapping"

    BROKERS=""
    while read -r rank host; do
        BROKERS+="${BROKERS:+,}$host:$((PORT + rank))"

        if [ "$rank" -eq 0 ]; then
            RANK0_HOST=$host
        fi
    done <<< "$mapping"

    srun "${srun_opts[@]}" ./build/brokerd "$PORT" "$DATA_ROOT/b$n" &
    CLUSTER_PID=$!

    for _ in $(seq 60); do
        if ./build/mbcli --host "$RANK0_HOST" --port "$PORT" topic-list > /dev/null 2>&1; then
            sleep 2
            echo "Clúster de $n brokers listo: $BROKERS"
            return 0
        fi
        sleep 1
    done

    echo "El clúster de $n brokers no respondió" >&2
    return 1
}

stop_cluster() {
    ./build/mbcli --host "$RANK0_HOST" --port "$PORT" shutdown > /dev/null 2>&1

    for _ in $(seq 30); do
        kill -0 "$CLUSTER_PID" 2> /dev/null || return 0
        sleep 1
    done

    kill "$CLUSTER_PID" 2> /dev/null
    wait "$CLUSTER_PID" 2> /dev/null
}

bench() {
    ./build/mbbench --brokers "$BROKERS" "$@" $COMMON
}

for n in 1 2 3; do
    start_cluster "$n" || continue
    bench --topic escala_b$n --create-topic --partitions 3 --replication 1 \
        --producers 1 --consumers 1 --acks 1 --csv "$CSV_DIR/escala_brokers.csv"
    stop_cluster
done

start_cluster 3 || exit 1

for p in 1 2 3 6; do
    bench --topic escala_p$p --create-topic --partitions "$p" --replication 1 \
        --producers 1 --consumers 1 --acks 1 --csv "$CSV_DIR/escala_particiones.csv"
done

for rf in 1 2 3; do
    for acks in 0 1 all; do
        bench --topic replica${rf}_ack$acks --create-topic --partitions 3 --replication "$rf" \
            --producers 1 --consumers 1 --acks "$acks" --csv "$CSV_DIR/replicacion.csv"
    done
done

for c in 1 2 3; do
    bench --topic escala_c$c --create-topic --partitions 2 --replication 2 \
        --producers 1 --consumers "$c" --acks all --timeout 15000 \
        --csv "$CSV_DIR/escala_consumidores.csv"
done

bench --topic claves_normal --create-topic --partitions 3 --replication 2 \
    --producers 1 --consumers 1 --keys 256 --hot-key-ratio 0 --acks all \
    --csv "$CSV_DIR/clave_caliente.csv"
bench --topic claves_caliente --create-topic --partitions 3 --replication 2 \
    --producers 1 --consumers 1 --keys 256 --hot-key-ratio 0.9 --acks all \
    --csv "$CSV_DIR/clave_caliente.csv"

stop_cluster

srun --ntasks-per-node=1 rm -rf "${DATA_ROOT:?}"

echo "CSV en $CSV_DIR"
