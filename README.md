## Alteryx to Databricks Converter

A pragmatic Python tool to assist in migrating Alteryx workflows (`.yxmd`, `.yxmc`) to Databricks by generating a PySpark script that mirrors the workflow steps.

### What it does
- Parses Alteryx XML to build a best-effort DAG of tools and connections
- Maps common tools (Input, Select, Filter, Formula, Join, Union, Sort, Summarize, Output) to PySpark DataFrame operations
- Emits a Databricks-friendly `.py` notebook-style script

### Install
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Usage
```bash
python -m alteryx_to_databricks.cli \
  --input /path/to/workflow.yxmd \
  --output /path/to/workflow_databricks.py
```

- Add `--debug` to print parsed graph details.
- The generated script may contain placeholders for connection strings, file paths, and join keys. Review and fill in as needed.

### Notes
- Alteryx workflows vary widely; this tool applies heuristics and may not capture every edge case.
- For unsupported tools, the converter will insert a stub indicating manual migration is needed.
