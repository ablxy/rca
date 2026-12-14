"""Adapt the read-only lineage-tool trace command to bounded MCP evidence."""
import json
import os
import re
import subprocess
import sys
from collections import defaultdict, deque
from pathlib import Path
from typing import Literal

from .limits import MAX_BYTES


def _size(value):
    return len(json.dumps(value).encode())


class ResponseBudget:
    """Reserve space for a whole edge and its endpoint before returning either."""

    def __init__(self, result):
        self.result = result
        self.remaining = MAX_BYTES - _size(result)

    def add(self, **groups):
        # ", " is an upper bound on the separator for each new list member.
        cost = sum(_size(item) + 2 for items in groups.values() for item in items)
        if cost > self.remaining:
            self.result["truncated"] = True
            return False
        for field, items in groups.items():
            self.result[field].extend(items)
        self.remaining -= cost
        return True


def _nodes_by_id(records):
    nodes = {}
    if isinstance(records, dict):
        records = [dict(record, id=node_id) for node_id, record in records.items()]
    if not isinstance(records, list):
        raise ValueError("Expected trace nodes")
    for record in records:
        if isinstance(record, str):
            record = {"id": record}
        node_id = record["id"]
        if not isinstance(node_id, str) or not node_id or node_id in nodes:
            raise ValueError("Invalid node ID")
        fields = ("id", "name", "type", "path", "status", "no_ddl", "parent", "depth")
        nodes[node_id] = {key: record[key] for key in fields if key in record}
    return nodes


def _deprecated(node):
    node_type, _, relative_id = node["id"].partition(":")
    paths = (relative_id, node.get("path") or "")
    return node.get("type", node_type) == "dataset" and any(
        "废弃" in path.replace("\\", "/").split("/")[:-1] for path in paths
    )


def _markdown_references(path, needed):
    """Read classified reference tables with explicit source, kind and target columns."""
    try:
        lines = path.read_text(encoding="utf-8-sig").splitlines()
    except (OSError, UnicodeError):
        return [], [f"{status} references unknown: dangling-report.md is unavailable" for status in needed]

    columns = {
        "source": {"source", "from", "来源", "来源节点", "源节点", "引用方"},
        "kind": {"kind", "关系", "关系类型", "引用类型"},
        "target": {"target", "目标", "引用目标", "目标名", "目标名称"},
        "category": {"category", "分类", "类别"}, "candidates": {"candidates", "候选", "候选节点"},
        "evidence": {"evidence", "证据", "证据文件"},
    }
    references = []
    headers = {}
    status = None
    section_level = 0
    recognized = set()
    incomplete = set()
    for line in lines:
        line = line.strip()
        if line.startswith("#"):
            heading = line.lstrip("# ").lower()
            sections = [key for key, labels in (("dangling", ("悬空", "dangling")),
                                                ("ambiguous", ("歧义", "ambiguous")))
                        if any(label in heading for label in labels)]
            level = len(line) - len(line.lstrip("#"))
            if len(sections) == 1 and sections[0] in needed:
                status = sections[0]
                section_level = level
            elif sections or level <= section_level:
                status = None
            headers = {}
        elif status and "|" in line:
            cells = [cell.strip().strip("`").strip() for cell in line.strip("|").split("|")]
            if all(re.fullmatch(r":?-+:?", cell) for cell in cells):
                continue
            mapped = {key: index for index, cell in enumerate(cells)
                      for key, labels in columns.items() if cell.lower() in labels}
            if {"source", "kind", "target"} <= mapped.keys():
                headers = mapped
                recognized.add(status)
            elif headers and max(headers.values()) < len(cells):
                record = {key: cells[index] for key, index in headers.items()}
                if all(record[key] for key in ("source", "kind", "target")):
                    references.append({**record, "status": status})
                else:
                    incomplete.add(status)
            else:
                incomplete.add(status)
        elif not line:
            headers = {}
        elif status:
            incomplete.add(status)
    gaps = [f"{status} references incomplete: could not verify the section in dangling-report.md"
            for status in needed if status not in recognized or status in incomplete]
    return references, gaps


def _references(data, path):
    references = []
    missing = []
    for status in ("dangling", "ambiguous"):
        if status not in data:
            missing.append(status)
            continue
        for ref in data[status]:
            references.append({**ref, "status": status})
    if missing:
        reported, gaps = _markdown_references(path.with_name("dangling-report.md"), missing)
        return references + reported, gaps
    return references, []


def _bfs_edges(nodes, edges, root, direction, excluded):
    """Order the returned subgraph before truncation. Keep back and parallel edges."""
    origin, neighbor = ("target", "source") if direction == "up" else ("source", "target")
    adjacent = defaultdict(list)
    for edge in edges:
        endpoints = (edge[origin], edge[neighbor])
        if not edge["kind"] or any(key not in nodes for key in endpoints):
            raise ValueError("Invalid trace edge")
        if not excluded.intersection(endpoints):
            adjacent[edge[origin]].append(edge)

    queue = deque([root])
    while queue:
        current = queue.popleft()
        for edge in adjacent[current]:
            node = nodes[edge[neighbor]]
            if "bfs_depth" not in node:
                node["bfs_depth"] = nodes[current]["bfs_depth"] + 1
                queue.append(node["id"])
            yield edge


def _compact_trace(data, path, query, kinds, direction):
    nodes = _nodes_by_id(data["nodes"])
    root = data.get("root") or data.get("start") or query
    if isinstance(root, dict):
        root = root["id"]
    if not isinstance(root, str) or not nodes or not isinstance(data["edges"], list):
        raise ValueError("Invalid trace result")
    if root not in nodes and ("root" in data or "start" in data):
        raise ValueError("Unknown root in trace result")
    if len(nodes) == 1:
        root = next(iter(nodes))
    excluded = {key for key, node in nodes.items() if _deprecated(node)}
    if root in excluded:
        return {"status": "not_found"}

    references, gaps = _references(data, path)
    if excluded:
        gaps.append("已排除废弃目录下的数据集及其直接关联边。")
    result = {"status": "ok", "root": root, "nodes": [], "edges": [], "references": [],
              "gaps": gaps, "truncated": bool(data.get("truncated")),
              "depth_limited": bool(data.get("depth_limited"))}
    budget = ResponseBudget(result)
    if root not in nodes:
        return {"status": "unavailable", "gap": "Trace lacks a resolved root ID"}
    nodes[root]["bfs_depth"] = 0
    if not budget.add(nodes=[nodes[root]]):
        return {"status": "unavailable", "gap": "Root node exceeds the response limit"}
    included = {root}
    for edge in _bfs_edges(nodes, data["edges"], root, direction, excluded):
        new_ids = [key for key in (edge["source"], edge["target"]) if key not in included]
        record = {key: edge.get(key) for key in ("source", "target", "kind", "evidence", "confidence")}
        if not budget.add(edges=[record], nodes=[nodes[key] for key in new_ids]):
            break
        included.update(new_ids)

    for ref in references:
        if ref["source"] in included and (not kinds or ref["kind"] in kinds):
            record = {key: ref[key] for key in ("source", "kind", "target", "status",
                      "category", "candidates", "evidence") if key in ref}
            if not budget.add(references=[record]):
                break
    if _size(result) > MAX_BYTES:
        return {"status": "unavailable", "gap": "Trace metadata exceeds the response limit"}
    return result


def _lookup_failure(status, candidates, truncated=False):
    if status == "not_found":
        return {"status": status}
    if status != "ambiguous" or not isinstance(candidates, list):
        raise ValueError("Unknown lookup status")
    result = {"status": status, "candidates": [], "truncated": truncated}
    budget = ResponseBudget(result)
    for candidate in candidates:
        node_id = candidate["id"] if isinstance(candidate, dict) else candidate
        if not isinstance(node_id, str):
            raise ValueError("Invalid candidate")
        if not budget.add(candidates=[node_id]):
            break
    return result


def _cli_failure(message):
    # Accept explicit text lookup diagnostics without relaying raw subprocess errors.
    if "No module named lineage_tool" in message:
        return {"status": "unavailable", "gap": "Install lineage-tool or set ETL_LINEAGE_PYTHON"}
    if re.search(r"ambiguous|歧义|多个匹配|匹配到多个", message, re.I):
        ids = re.findall(r"(?m)^\s*(?:[-*]\s*)?([a-z_]+:[^\s]+)", message)
        return _lookup_failure("ambiguous", ids)
    if re.search(r"node not found|unknown node|未找到节点|找不到节点|节点不存在", message, re.I):
        return {"status": "not_found"}
    return {"status": "unavailable", "gap": "lineage-tool trace failed; check the CLI and scan"}


def trace(node: str, direction: Literal["up", "down"] = "up", depth: int | None = None,
          kinds: list[str] | None = None) -> dict:
    """Delegate node resolution, edge selection and traversal to lineage-tool."""
    node = node.strip()
    if not node or direction not in ("up", "down") or (depth is not None and depth < 0):
        raise ValueError("Supply a node, up/down direction and nonnegative depth")
    location = os.getenv("ETL_LINEAGE_GRAPH")
    if not location:
        return {"status": "unavailable", "gap": "ETL_LINEAGE_GRAPH is not configured"}
    path = Path(location)
    if not path.is_file():
        return {"status": "unavailable", "gap": "ETL_LINEAGE_GRAPH is not a readable scan file"}
    python = os.getenv("ETL_LINEAGE_PYTHON") or sys.executable
    command = [python, "-m", "lineage_tool", "trace", f"--{direction}", "--graph", str(path),
               "--format", "json"]
    if depth is not None:
        command.extend(["--depth", str(depth)])
    for kind in kinds or ():
        command.append(f"--kind={kind}")
    # Keep model input positional, even when a node name starts with a dash.
    command.extend(["--", node])
    env = {key: os.environ[key] for key in ("PATH", "PYTHONPATH", "SYSTEMROOT") if key in os.environ}
    env["PYTHONIOENCODING"] = "utf-8"
    try:
        completed = subprocess.run(command, env=env, stdin=subprocess.DEVNULL, capture_output=True,
                                   timeout=20)
    except subprocess.TimeoutExpired:
        return {"status": "unavailable", "gap": "lineage-tool trace timed out"}
    except (OSError, ValueError):
        return {"status": "unavailable", "gap": "Cannot run lineage-tool; check ETL_LINEAGE_PYTHON"}

    try:
        data = json.loads(completed.stdout)
    except (ValueError, RecursionError):
        if completed.returncode:
            return _cli_failure((completed.stderr or completed.stdout).decode("utf-8", "replace"))
        return {"status": "unavailable", "gap": "lineage-tool trace returned invalid JSON"}
    try:
        status = data.get("status", "ok")
        if status in ("not_found", "ambiguous"):
            return _lookup_failure(status, data.get("candidates", []), bool(data.get("truncated")))
        if completed.returncode or status != "ok":
            return _cli_failure(completed.stderr.decode("utf-8", "replace"))
        return _compact_trace(data, path, node, kinds, direction)
    except (KeyError, TypeError, ValueError, AttributeError, RecursionError):
        return {"status": "unavailable", "gap": "Unsupported lineage-tool trace JSON; check CLI version"}
