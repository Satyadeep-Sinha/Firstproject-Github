from __future__ import annotations

import argparse
from pathlib import Path

from .alteryx_parser import parse_alteryx_workflow
from .generator import generate_pyspark_script


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Convert an Alteryx workflow (.yxmd/.yxmc) into a Databricks PySpark script",
    )
    p.add_argument("--input", required=True, help="Path to Alteryx workflow file (.yxmd/.yxmc)")
    p.add_argument("--output", required=True, help="Path to write generated .py script")
    p.add_argument("--debug", action="store_true", help="Print parsed graph details to stderr")
    return p


def main() -> None:
    args = build_arg_parser().parse_args()

    graph = parse_alteryx_workflow(args.input, debug=args.debug)
    code = generate_pyspark_script(graph)

    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(code, encoding="utf-8")

    print(f"Generated: {out_path}")


if __name__ == "__main__":
    main()