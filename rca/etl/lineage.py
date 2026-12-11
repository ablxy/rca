"""Read a lineage-tool scan and trace the stored data-flow edges in either direction."""
import json
import os
import re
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

    def add(self, **entries):
        # ", " is an upper bound on the separator for each new list member.
        cost = sum(_size(item) + 2 for item in entries.values())
        if cost > self.remaining:
            self.result["truncated"] = True
            return False
        for field, item in entries.items():
            self.result[field].append(item)
        self.remaining -= cost
        return True


def _nodes_by_id(records):
    nodes = {}
    if isinstance(records, dict):
        records = [dict(record, id=node_id) for node_id, record in records.items()]
    if not isinstance(records, list):
        raise ValueError("Expected scan nodes")
    for record in records:
        node_id = record["id"]
        if not isinstance(node_id, str) or not node_id or node_id in nodes:
            raise ValueError("Invalid node ID")
        nodes[node_id] = {key: record[key] for key in
                          ("id", "name", "type", "path", "status", "no_ddl") if key in record}
    return nodes


def _deprecated(node):
    node_type, _, relative_id = node["id"].partition(":")
    paths = (relative_id, node.get("path") or "")
    return node.get("type", node_type) == "dataset" and any(
        "废弃" in path.replace("\\", "/").split("/")[:-1] for path in paths
    )


def _matches(node, name):
    suffix = node["id"].partition(":")[2].replace("\\", "/").rsplit("/", 1)[-1]
    if name in (node.get("name"), suffix):
        return True
    return node["id"].startswith("table:") and name == suffix.rsplit(".", 1)[-1]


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


def _references(scan, path):
    references = []
    missing = []
    for status in ("dangling", "ambiguous"):
        if status not in scan:
            missing.append(status)
            continue
        for ref in scan[status]:
            references.append({**ref, "status": status})
    if missing:
        reported, gaps = _markdown_references(path.with_name("dangling-report.md"), missing)
        return references + reported, gaps
    return references, []


def _subgraph(scan, path, query, direction, depth, kinds):
    nodes = _nodes_by_id(scan["nodes"])
    active = {key: value for key, value in nodes.items() if not _deprecated(value)}
    if query in active:
        root = query
    else:
        matches = [key for key, node in active.items() if _matches(node, query)]
        if not matches:
            return {"status": "not_found"}
        if len(matches) > 1:
            result = {"status": "ambiguous", "candidates": [], "truncated": False}
            budget = ResponseBudget(result)
            for candidate in matches:
                if not budget.add(candidates=candidate):
                    break
            return result
        root = matches[0]

    owner, neighbor = ("target", "source") if direction == "up" else ("source", "target")
    adjacency = defaultdict(list)
    for edge in scan["edges"]:
        source, target, kind = edge["source"], edge["target"], edge["kind"]
        if source not in nodes or target not in nodes:
            raise ValueError("Unregistered endpoint in resolved graph")
        if source in active and target in active and (kinds is None or kind in kinds):
            adjacency[edge[owner]].append(edge)

    references, gaps = _references(scan, path)
    result = {"status": "ok", "root": root, "nodes": [], "edges": [], "references": [],
              "gaps": gaps, "truncated": False, "depth_limited": False}
    budget = ResponseBudget(result)
    if not budget.add(nodes=active[root]):
        return {"status": "unavailable", "gap": "Root node exceeds the response limit"}
    pending = deque([(root, 0)])
    seen = {root}
    while pending:
        node_id, distance = pending.popleft()
        if distance == depth:
            if adjacency[node_id]:
                result["depth_limited"] = True
            continue
        for edge in adjacency[node_id]:
            next_id = edge[neighbor]
            entries = {"edges": {key: edge.get(key) for key in
                                 ("source", "target", "kind", "evidence", "confidence")}}
            if next_id not in seen:
                entries["nodes"] = active[next_id]
            if not budget.add(**entries):
                pending.clear()
                break
            if next_id not in seen:
                seen.add(next_id)
                pending.append((next_id, distance + 1))

    for ref in references:
        if ref["source"] in seen and (kinds is None or ref["kind"] in kinds):
            record = {key: ref[key] for key in ("source", "kind", "target", "status",
                      "category", "candidates", "evidence") if key in ref}
            if not budget.add(references=record):
                break
    return result


def trace(node: str, direction: Literal["up", "down"] = "up", depth: int | None = None,
          kinds: list[str] | None = None) -> dict:
    """Trace a name or full ID in a static scan. Up follows incoming data, down follows impact."""
    if not node.strip() or direction not in ("up", "down") or (depth is not None and depth < 0):
        raise ValueError("Supply a node, up/down direction and nonnegative depth")
    location = os.getenv("ETL_LINEAGE_GRAPH")
    if not location:
        return {"status": "unavailable", "gap": "ETL_LINEAGE_GRAPH is not configured"}
    path = Path(location)
    try:
        with path.open(encoding="utf-8-sig") as stream:
            scan = json.load(stream)
        return _subgraph(scan, path, node.strip(), direction, depth,
                         set(kinds) if kinds is not None else None)
    except (OSError, UnicodeError, ValueError, TypeError, KeyError, AttributeError, RecursionError):
        return {"status": "unavailable", "gap": "Could not read a valid lineage scan"}
