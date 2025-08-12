from __future__ import annotations

import re
import sys
from pathlib import Path
from typing import Any, Dict, Optional
from xml.etree import ElementTree as ET

from .models import ToolNode, WorkflowGraph


def _text_or_none(element: Optional[ET.Element]) -> Optional[str]:
    if element is None:
        return None
    text = element.text or ""
    return text.strip() or None


def _element_to_dict(element: ET.Element) -> Dict[str, Any]:
    data: Dict[str, Any] = {}
    # Include attributes
    if element.attrib:
        data.update({f"@{k}": v for k, v in element.attrib.items()})
    # Children
    children = list(element)
    if not children:
        if element.text and element.text.strip():
            data[element.tag] = element.text.strip()
        return data
    for child in children:
        child_dict = _element_to_dict(child)
        if child.tag in data:
            # Convert to list if multiple same tags
            prior = data[child.tag]
            if isinstance(prior, list):
                prior.append(child_dict)
            else:
                data[child.tag] = [prior, child_dict]
        else:
            data[child.tag] = child_dict
    return data


_TOOL_TYPE_MAP = [
    (re.compile(r"Input", re.I), "Input Data"),
    (re.compile(r"Output", re.I), "Output Data"),
    (re.compile(r"Select", re.I), "Select"),
    (re.compile(r"Filter", re.I), "Filter"),
    (re.compile(r"Formula", re.I), "Formula"),
    (re.compile(r"Join", re.I), "Join"),
    (re.compile(r"Union", re.I), "Union"),
    (re.compile(r"Sort", re.I), "Sort"),
    (re.compile(r"Summari[sz]e", re.I), "Summarize"),
]


def _friendly_tool_type(plugin_text: str | None, node_name: str | None) -> str:
    source = plugin_text or node_name or "Unknown"
    for pattern, friendly in _TOOL_TYPE_MAP:
        if pattern.search(source or ""):
            return friendly
    return "Unknown"


def parse_alteryx_workflow(xml_path: str | Path, debug: bool = False) -> WorkflowGraph:
    path = Path(xml_path)
    if not path.exists():
        raise FileNotFoundError(f"Alteryx workflow not found: {path}")

    try:
        tree = ET.parse(str(path))
    except ET.ParseError as ex:
        raise ValueError(f"Failed to parse XML: {ex}") from ex

    root = tree.getroot()

    graph = WorkflowGraph()

    # Heuristic: nodes may be under tags named Tool, Node, or similar
    # Collect any element that has a ToolID attribute as a node
    candidates = root.findall('.//*[@ToolID]')
    seen_ids: set[str] = set()
    for elem in candidates:
        node_id = elem.attrib.get("ToolID") or elem.attrib.get("NodeID")
        if not node_id or node_id in seen_ids:
            continue
        seen_ids.add(node_id)

        gui = elem.find(".//GuiSettings")
        plugin_text = None
        name_text = None
        if gui is not None:
            plugin_text = gui.attrib.get("Plugin") or gui.attrib.get("@Plugin")
            name_text = gui.attrib.get("Name") or gui.attrib.get("@Name")
        if not name_text:
            name_text = elem.attrib.get("Name")

        tool_type = _friendly_tool_type(plugin_text, name_text)

        # Best-effort properties extraction from 'Properties/Configuration' subtree
        properties: Dict[str, Any] = {}
        props_elem = elem.find(".//Properties/Configuration")
        if props_elem is not None:
            properties = _element_to_dict(props_elem)
        else:
            # Fallback: take the element sub-tree
            properties = _element_to_dict(elem)

        node = ToolNode(node_id=node_id, tool_type=tool_type, name=name_text, properties=properties)
        graph.add_node(node)

    # Heuristic for connections: look for any Connection elements that reference ToolIDs
    for conn in root.findall('.//Connection'):
        # Try a variety of attribute conventions used in different Alteryx versions
        from_id = (
            conn.attrib.get("From")
            or conn.attrib.get("Source")
            or conn.attrib.get("Src")
            or conn.attrib.get("SourceToolID")
            or conn.attrib.get("Origin")
        )
        to_id = (
            conn.attrib.get("To")
            or conn.attrib.get("Destination")
            or conn.attrib.get("Dst")
            or conn.attrib.get("DestinationToolID")
            or conn.attrib.get("Target")
        )
        # Some schemas embed endpoints in children
        if not from_id:
            endpoint = conn.find(".//Origin") or conn.find(".//Source")
            if endpoint is not None:
                from_id = endpoint.attrib.get("ToolID") or _text_or_none(endpoint)
        if not to_id:
            endpoint = conn.find(".//Target") or conn.find(".//Destination")
            if endpoint is not None:
                to_id = endpoint.attrib.get("ToolID") or _text_or_none(endpoint)

        if from_id and to_id:
            graph.add_edge(from_id, to_id)

    # If no edges were found, fall back to a sequential chain by sorted ToolID
    if not graph.edges and graph.nodes:
        sorted_ids = sorted(graph.nodes.keys(), key=lambda x: int(re.sub(r"\D", "", x)) if re.search(r"\d", x or "") else x)
        for i in range(len(sorted_ids) - 1):
            graph.add_edge(sorted_ids[i], sorted_ids[i + 1])

    if debug:
        print("Parsed nodes:", file=sys.stderr)
        for n in graph.nodes.values():
            print(f"  {n.node_id}: {n.tool_type} ({n.name})", file=sys.stderr)
        print("Parsed edges:", file=sys.stderr)
        for e in graph.edges:
            print(f"  {e[0]} -> {e[1]}", file=sys.stderr)

    return graph