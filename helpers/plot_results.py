import argparse
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


MARKERS = ["o", "s", "^", "D", "x", "*"]


def read_series(file_name, label, y_column):
    x_values = []
    y_values = []
    path = Path(file_name)

    with path.open(newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            x_values.append(float(row["time"]))
            y_values.append(float(row[y_column]))

    return x_values, y_values, label


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--series", nargs=2, action="append", metavar=("CSV", "LABEL"), required=True)
    parser.add_argument("--y-column", required=True)
    parser.add_argument("--xlabel", required=True)
    parser.add_argument("--ylabel", required=True)
    parser.add_argument("--title", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--yscale", choices=("linear", "log", "symlog"), default="linear")
    parser.add_argument("--y-multiplier", type=float, default=1.0)
    parser.add_argument("--vline", nargs=2, action="append", metavar=("X", "LABEL"))
    args = parser.parse_args()

    plt.figure(figsize=(9, 5))
    colors = plt.rcParams["axes.prop_cycle"].by_key()["color"]
    for index, (file_name, label) in enumerate(args.series):
        color = colors[index % len(colors)]
        x_values, y_values, label = read_series(file_name, label, args.y_column)
        if args.y_multiplier != 1.0:
            y_values = [value * args.y_multiplier for value in y_values]
        plt.plot(
            x_values,
            y_values,
            marker=MARKERS[index % len(MARKERS)],
            markersize=3,
            linewidth=1.5,
            alpha=0.62,
            color=color,
            label=label,
        )

    if args.vline:
        for x_value, label in args.vline:
            plt.axvline(
                float(x_value),
                color="red",
                linestyle="--",
                linewidth=1.2,
                alpha=0.8,
                label=label,
            )

    if args.yscale == "log":
        plt.yscale("log")
    elif args.yscale == "symlog":
        plt.yscale("symlog", linthresh=1)

    plt.xlabel(args.xlabel)
    plt.ylabel(args.ylabel)
    plt.title(args.title)
    plt.grid(True, alpha=0.3)
    plt.legend(loc="upper right", framealpha=0.72)
    plt.tight_layout()

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    plt.savefig(out, dpi=160)
    print("File saved in:", out)


if __name__ == "__main__":
    main()
