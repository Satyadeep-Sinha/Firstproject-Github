from __future__ import annotations

from typing import Dict, List, Tuple

from .models import ToolNode, WorkflowGraph


def _node_var(node_id: str) -> str:
    sanitized = ''.join(ch if ch.isalnum() else '_' for ch in node_id)
    return f"df_{sanitized}"


def _gen_input(node: ToolNode) -> str:
    props = node.properties or {}
    path = props.get("File") or props.get("Path") or props.get("@Path")
    table = props.get("Table") or props.get("@Table")
    odbc = props.get("OdbcConnectString") or props.get("@OdbcConnectString")

    if path:
        return (
            f"spark.read.format('csv').option('header', 'true').load({repr(path)})"
        )
    if table:
        return f"spark.table({repr(str(table))})"
    if odbc:
        return (
            "(spark.read.format('jdbc')"
            ".option('url', '<jdbc_url_from_odbc>')"
            ".option('dbtable', '<table>')"
            ".option('user', '<user>')"
            ".option('password', '<password>').load())"
        )
    return "spark.createDataFrame([], schema=None)  # TODO: provide source"


def _gen_select(input_var: str, node: ToolNode) -> str:
    selected = node.properties.get("Fields") or node.properties.get("SelectFields")
    if isinstance(selected, list):
        cols = [repr(c) for c in selected]
        return f"{input_var}.select({', '.join(cols)})"
    # Pass-through if unknown
    return input_var


def _gen_filter(input_var: str, node: ToolNode) -> str:
    expr = (
        node.properties.get("Expression")
        or node.properties.get("WhereClause")
        or node.properties.get("FilterExpression")
    )
    if isinstance(expr, dict):
        expr = expr.get("Expression")
    if expr:
        return f"{input_var}.filter({repr(str(expr))})"
    return input_var


def _gen_formula(input_var: str, node: ToolNode) -> str:
    # Expect properties like { 'Expressions': [ {'Field': 'new_col', 'Expression': '...'} ] }
    expressions = node.properties.get("Expressions") or node.properties.get("Expression")
    code = input_var
    if isinstance(expressions, list):
        for expr in expressions:
            field = expr.get("Field") or expr.get("@Field") or "new_col"
            formula = expr.get("Expression") or expr.get("@Expression") or "NULL"
            code = f"{code}.withColumn({repr(field)}, F.expr({repr(str(formula))}))"
    elif isinstance(expressions, dict):
        field = expressions.get("Field") or expressions.get("@Field") or "new_col"
        formula = expressions.get("Expression") or expressions.get("@Expression") or "NULL"
        code = f"{code}.withColumn({repr(field)}, F.expr({repr(str(formula))}))"
    return code


def _gen_join(left_var: str, right_var: str, node: ToolNode) -> str:
    join_type = (node.properties.get("JoinType") or node.properties.get("@JoinType") or "inner").lower()
    keys = node.properties.get("JoinKeys") or []
    if isinstance(keys, dict):
        left_key = keys.get("Left") or keys.get("left")
        right_key = keys.get("Right") or keys.get("right")
        if left_key and right_key:
            condition = f"{left_var}.{left_key} == {right_var}.{right_key}"
            return f"{left_var}.join({right_var}, {condition}, '{join_type}')"
    if isinstance(keys, list) and keys:
        # Assume same-named keys
        cols = [repr(k) for k in keys]
        return f"{left_var}.join({right_var}, [{', '.join(cols)}], '{join_type}')"
    return f"{left_var}.crossJoin({right_var})  # TODO: set proper join keys"


def _gen_union(input_vars: List[str]) -> str:
    code = input_vars[0]
    for v in input_vars[1:]:
        code = f"{code}.unionByName({v}, allowMissingColumns=True)"
    return code


def _gen_sort(input_var: str, node: ToolNode) -> str:
    order = node.properties.get("OrderBy") or node.properties.get("SortFields")
    if isinstance(order, list) and order:
        cols = []
        for item in order:
            col_name = item.get("Field") or item.get("@Field") or item.get("Column")
            descending = str(item.get("Descending") or item.get("@Descending") or "false").lower() == "true"
            if col_name:
                cols.append(f"F.col({repr(col_name)}).{'desc' if descending else 'asc'}()")
        if cols:
            return f"{input_var}.orderBy({', '.join(cols)})"
    return input_var


def _gen_summarize(input_var: str, node: ToolNode) -> str:
    group_by = node.properties.get("GroupBy") or []
    aggs = node.properties.get("Aggregations") or []

    gb_cols = []
    if isinstance(group_by, list):
        for g in group_by:
            col_name = g.get("Field") or g.get("@Field")
            if col_name:
                gb_cols.append(f"F.col({repr(col_name)})")

    agg_exprs: List[str] = []
    if isinstance(aggs, list):
        for a in aggs:
            func = (a.get("Function") or a.get("@Function") or "count").lower()
            target = a.get("Field") or a.get("@Field")
            alias = a.get("Alias") or a.get("@Alias") or (f"{func}_{target}" if target else func)
            if target:
                agg_exprs.append(f"F.{func}(F.col({repr(target)})).alias({repr(alias)})")
            else:
                agg_exprs.append(f"F.{func}().alias({repr(alias)})")

    if gb_cols and agg_exprs:
        return f"{input_var}.groupBy({', '.join(gb_cols)}).agg({', '.join(agg_exprs)})"
    if agg_exprs:
        return f"{input_var}.agg({', '.join(agg_exprs)})"
    return input_var


def _gen_output(input_var: str, node: ToolNode) -> str:
    props = node.properties or {}
    path = props.get("File") or props.get("Path") or props.get("@Path")
    format_ = (props.get("Format") or props.get("@Format") or "delta").lower()
    mode = (props.get("Mode") or props.get("@Mode") or "overwrite").lower()
    if path:
        return f"{input_var}.write.format({repr(format_)}).mode({repr(mode)}).save({repr(path)})"
    table = props.get("Table") or props.get("@Table")
    if table:
        return f"{input_var}.write.format({repr(format_)}).mode({repr(mode)}).saveAsTable({repr(str(table))})"
    return f"{input_var}.show(20)  # TODO: provide output path or table"


def generate_pyspark_script(graph: WorkflowGraph) -> str:
    lines: List[str] = []
    lines.append("# Databricks notebook source")
    lines.append("from pyspark.sql import functions as F")
    lines.append("from pyspark.sql import types as T")
    lines.append("")

    order = graph.topological_sort()

    # Track assigned variables per node id
    df_vars: Dict[str, str] = {node_id: _node_var(node_id) for node_id in order}

    for node_id in order:
        node = graph.nodes[node_id]
        var_name = df_vars[node_id]
        input_vars = [df_vars[i] for i in node.inputs]

        if node.tool_type == "Input Data":
            expr = _gen_input(node)
            lines.append(f"{var_name} = {expr}")
        elif node.tool_type == "Select":
            base = input_vars[0] if input_vars else "None"
            expr = _gen_select(base, node)
            lines.append(f"{var_name} = {expr}")
        elif node.tool_type == "Filter":
            base = input_vars[0] if input_vars else "None"
            expr = _gen_filter(base, node)
            lines.append(f"{var_name} = {expr}")
        elif node.tool_type == "Formula":
            base = input_vars[0] if input_vars else "None"
            expr = _gen_formula(base, node)
            lines.append(f"{var_name} = {expr}")
        elif node.tool_type == "Join":
            left = input_vars[0] if len(input_vars) >= 1 else "None"
            right = input_vars[1] if len(input_vars) >= 2 else "None"
            expr = _gen_join(left, right, node)
            lines.append(f"{var_name} = {expr}")
        elif node.tool_type == "Union":
            if len(input_vars) >= 2:
                expr = _gen_union(input_vars)
                lines.append(f"{var_name} = {expr}")
            elif len(input_vars) == 1:
                lines.append(f"{var_name} = {input_vars[0]}")
            else:
                lines.append(f"{var_name} = spark.createDataFrame([], schema=None)")
        elif node.tool_type == "Sort":
            base = input_vars[0] if input_vars else "None"
            expr = _gen_sort(base, node)
            lines.append(f"{var_name} = {expr}")
        elif node.tool_type == "Summarize":
            base = input_vars[0] if input_vars else "None"
            expr = _gen_summarize(base, node)
            lines.append(f"{var_name} = {expr}")
        elif node.tool_type == "Output Data":
            base = input_vars[0] if input_vars else "None"
            expr = _gen_output(base, node)
            lines.append(expr)
        else:
            # Unknown tool: pass-through if possible
            if input_vars:
                lines.append(f"{var_name} = {input_vars[0]}")
            else:
                lines.append(f"{var_name} = spark.createDataFrame([], schema=None)")
            lines.append(f"# NOTE: Unsupported tool type '{node.tool_type}' requires manual migration")

        lines.append("")

    # Emit a final alias for the last node for convenience
    if order:
        lines.append(f"final_df = {df_vars[order[-1]]}")
        lines.append("final_df.show(20)")

    return "\n".join(lines)