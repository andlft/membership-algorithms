import argparse
import os
import subprocess
import tempfile
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--output")

    args = parser.parse_args()
    config_file = Path(args.config)

    classpath = str(Path("build") / "classes") + os.pathsep + str(Path("lib") / "*")

    if args.output:
        output_file = Path(args.output)
        output_text = str(output_file).replace(os.sep, "/")
        config_text = config_file.read_text()
        lines = []
        replaced = False
        for line in config_text.splitlines():
            if line.strip().startswith("control.observe.out"):
                lines.append("control.observe.out " + output_text)
                replaced = True
            else:
                lines.append(line)
        if not replaced:
            lines.append("control.observe.out " + output_text)

        temp_config = tempfile.NamedTemporaryFile("w", delete=False, suffix=".cfg", dir=".")
        with temp_config:
            temp_config.write("\n".join(lines) + "\n")
        config_file = Path(temp_config.name)

    try:
        subprocess.run([
            "java",
            "-cp", classpath,
            "peersim.Simulator",
            str(config_file),
        ], check=True)
    finally:
        if args.output:
            config_file.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
