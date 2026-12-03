import csv
import math
import socket
import argparse
import statistics
from pathlib import Path
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt


HOSTNAME = socket.gethostname()
METRICS_DIR = Path(__file__).resolve().parent

EXPERIMENTS = {
    "escala_brokers": ("brokers", "throughput_msg_s", "Brokers"),
    "escala_particiones": ("partitions", "throughput_msg_s", "Particiones"),
    "escala_consumidores": ("consumers", "consumer_msg_s", "Consumidores")
}


def read_csv(filename):
    with open(filename, newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def valid_row(row):
    if int(row["err"]) != 0:
        return False

    if int(row["consumer_errors"]) != 0:
        return False

    if int(row["ok"]) != int(row["total_msgs"]):
        return False

    if int(row["consumers"]) > 0:
        if int(row["consumed"]) != int(row["total_msgs"]):
            return False

    return True


def median_values(rows, group_field, metric):
    groups = defaultdict(list)

    for row in rows:
        if valid_row(row):
            n = float(row[group_field])
            value = float(row[metric])

            if math.isfinite(value):
                groups[n].append(value)

    results = {}

    for n in sorted(groups):
        values = groups[n]

        if len(values) >= 5:
            results[n] = statistics.median(values)
        else:
            print(f"Configuración {n:g}: {len(values)}/5 mediciones válidas")

    return results


def save_plot(directory, filename, title, xlabel, ylabel):
    plt.title(f"{title}\nComputadora: {HOSTNAME}")
    plt.xlabel(xlabel)
    plt.ylabel(ylabel)
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig(directory / filename, dpi=300, bbox_inches="tight")
    plt.close()


def amdahl(n, f):
    return 1 / ((1 - f) + f / n)


def estimate_parallel_fraction(resources, speedups):
    numerator = 0
    denominator = 0

    for n, speedup in zip(resources, speedups):
        if n > 1 and speedup > 0:
            x = 1 - 1 / n
            y = 1 - 1 / speedup

            numerator += x * y
            denominator += x * x

    if denominator == 0:
        return None

    return numerator / denominator


def plot_scaling(rows, experiment, directory):
    field, metric, xlabel = EXPERIMENTS[experiment]

    values = median_values(rows, field, metric)

    if 1 not in values or values[1] <= 0:
        print("Falta una referencia válida con un recurso.")
        return

    if len(values) < 2:
        print("Esperando más configuraciones para comparar.")
        return

    resources = list(values.keys())
    throughput = list(values.values())

    baseline = values[1]

    speedups = [value / baseline for value in throughput]
    efficiencies = [s / n * 100 for n, s in zip(resources, speedups)]

    f = estimate_parallel_fraction(resources, speedups)

    # Rendimiento

    plt.figure(figsize=(9, 5))
    plt.plot(resources, throughput, "o-", label="Rendimiento medido")
    plt.xticks(resources)

    save_plot(directory, "rendimiento.png",
              f"Rendimiento por {xlabel.lower()}",
              xlabel, "Mensajes por segundo")

    # Speedup

    plt.figure(figsize=(9, 5))
    plt.plot(resources, speedups, "o-", label="Speedup medido")
    plt.plot(resources, resources, "--", label="Speedup ideal")
    plt.xticks(resources)

    save_plot(directory, "speedup.png",
              f"Speedup por {xlabel.lower()}",
              xlabel, "Speedup")

    # Eficiencia

    plt.figure(figsize=(9, 5))
    plt.plot(resources, efficiencies, "o-", label="Eficiencia medida")
    plt.axhline(100, linestyle="--", label="Eficiencia ideal")
    plt.xticks(resources)

    save_plot(directory, "eficiencia.png",
              f"Eficiencia por {xlabel.lower()}",
              xlabel, "Eficiencia (%)")

    # Ley de Amdahl

    plt.figure(figsize=(9, 5))
    plt.plot(resources, speedups, "o-", label="Speedup medido")
    plt.plot(resources, resources, ":", label="Speedup ideal")

    valid_f = f is not None and 0 <= f <= 1

    if valid_f:
        theoretical = [amdahl(n, f) for n in resources]

        plt.plot(resources, theoretical, "--",
                 label=f"Amdahl (f = {f:.3f})")
    else:
        print("La fracción estimada no se ajusta al modelo de Amdahl.")

    plt.xticks(resources)

    save_plot(directory, "amdahl.png",
              f"Ley de Amdahl por {xlabel.lower()}",
              xlabel, "Speedup")

    # Resumen de resultados

    with open(directory / "resumen.csv", "w", newline="") as file:
        writer = csv.writer(file)

        writer.writerow([
            "computadora",
            field,
            "throughput",
            "speedup",
            "eficiencia",
            "amdahl",
            "fraccion_paralela"
        ])

        for n, value, s, e in zip(resources, throughput, speedups, efficiencies):
            prediction = amdahl(n, f) if valid_f else ""

            writer.writerow([
                HOSTNAME,
                int(n),
                round(value, 4),
                round(s, 4),
                round(e, 4),
                prediction,
                f
            ])


def plot_replication(rows, directory):
    metrics = {
        "throughput_msg_s": ("rendimiento.png", "Mensajes por segundo"),
        "p50_ms": ("latencia_p50.png", "Latencia P50 (ms)"),
        "p99_ms": ("latencia_p99.png", "Latencia P99 (ms)")
    }

    for metric, (filename, ylabel) in metrics.items():
        plt.figure(figsize=(9, 5))

        plotted = False

        for ack in ["0", "1", "-1"]:
            selected = [row for row in rows if row["acks"] == ack]

            values = median_values(selected, "replication", metric)

            if values:
                label = "all" if ack == "-1" else ack

                plt.plot(list(values.keys()), list(values.values()),
                         "o-", label=f"ACK {label}")

                plotted = True

        if plotted:
            plt.xticks([1, 2, 3])

            save_plot(directory, filename,
                      "Costo de replicación",
                      "Factor de replicación", ylabel)
        else:
            plt.close()


def plot_hot_key(rows, directory):
    metrics = {
        "throughput_msg_s": ("rendimiento.png", "Mensajes por segundo"),
        "p50_ms": ("latencia_p50.png", "Latencia P50 (ms)"),
        "p99_ms": ("latencia_p99.png", "Latencia P99 (ms)")
    }

    for metric, (filename, ylabel) in metrics.items():
        values = median_values(rows, "hot_key_ratio", metric)

        if not values:
            continue

        labels = [f"{ratio * 100:g}%" for ratio in values]

        plt.figure(figsize=(8, 5))
        plt.bar(labels, list(values.values()), label="Mediana medida")

        save_plot(directory, filename,
                  "Impacto de la clave caliente",
                  "Probabilidad de clave caliente", ylabel)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("csv", help="Archivo CSV generado por mbbench")

    parser.add_argument("--experiment", required=True, choices=[
        "escala_brokers",
        "escala_particiones",
        "escala_consumidores",
        "replicacion",
        "clave_caliente"
    ])

    args = parser.parse_args()

    rows = read_csv(args.csv)

    environments = sorted({row["env"] for row in rows})

    for env in environments:
        selected = [row for row in rows if row["env"] == env]

        directory = METRICS_DIR / HOSTNAME / env / args.experiment
        directory.mkdir(parents=True, exist_ok=True)

        if args.experiment in EXPERIMENTS:
            plot_scaling(selected, args.experiment, directory)

        elif args.experiment == "replicacion":
            plot_replication(selected, directory)

        elif args.experiment == "clave_caliente":
            plot_hot_key(selected, directory)

        print(f"Directorio de resultados: {directory}")


if __name__ == "__main__":
    main()
    