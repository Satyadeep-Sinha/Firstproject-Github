from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Tuple


@dataclass
class ToolNode:
    node_id: str
    tool_type: str
    name: str | None = None
    properties: Dict[str, Any] = field(default_factory=dict)
    inputs: List[str] = field(default_factory=list)
    outputs: List[str] = field(default_factory=list)


@dataclass
class WorkflowGraph:
    nodes: Dict[str, ToolNode] = field(default_factory=dict)
    edges: List[Tuple[str, str]] = field(default_factory=list)

    def add_node(self, node: ToolNode) -> None:
        self.nodes[node.node_id] = node

    def add_edge(self, from_id: str, to_id: str) -> None:
        if from_id not in self.nodes or to_id not in self.nodes:
            # Only add edges that refer to known nodes
            return
        self.edges.append((from_id, to_id))
        self.nodes[from_id].outputs.append(to_id)
        self.nodes[to_id].inputs.append(from_id)

    def topological_sort(self) -> List[str]:
        # Kahn's algorithm
        in_degree: Dict[str, int] = {node_id: 0 for node_id in self.nodes}
        for src, dst in self.edges:
            in_degree[dst] = in_degree.get(dst, 0) + 1

        zero_in = [node_id for node_id, deg in in_degree.items() if deg == 0]
        ordered: List[str] = []

        while zero_in:
            node_id = zero_in.pop(0)
            ordered.append(node_id)
            for _, dst in list(filter(lambda e: e[0] == node_id, self.edges)):
                in_degree[dst] -= 1
                if in_degree[dst] == 0:
                    zero_in.append(dst)

        # If cycle, append remaining nodes in arbitrary order to avoid crashing
        if len(ordered) < len(self.nodes):
            remaining = [n for n in self.nodes if n not in ordered]
            ordered.extend(remaining)
        return ordered