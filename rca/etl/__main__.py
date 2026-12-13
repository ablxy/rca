"""Run foreground or detached diagnostic cases; state is private to the local operator."""
import argparse
import asyncio
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from uuid import UUID, uuid4

from .agent import investigate


def save(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf8")
    tmp.replace(path)


def lineage_summary(key, item):
    result = item["result"]
    params = item["parameters"]
    node = params.get("node", "")
    heading = f"{key} · {node}"
    if result.get("status") == "not_found":
        return f"{heading}　图谱中查无此节点，请核对名称或完整 ID。"
    if result.get("status") == "ambiguous":
        more = "（候选列表已截断）" if result["truncated"] else ""
        return f"{heading}　请用完整 ID 选择同名节点{more}。\n" + "\n".join(result["candidates"])
    if result.get("status") != "ok":
        return f"{heading}　血缘追溯不可用。{result.get('gap', '请核对扫描产物。')}"

    scope = "下游" if params.get("direction") == "down" else "上游"
    if params.get("depth") is not None:
        scope += f" {params['depth']} 层"
    if params.get("kinds"):
        scope += f"（{'、'.join(params['kinds'])}）"
    lines = [f"{heading}　{result['root']} 的{scope}追溯返回 {len(result['edges'])} 条边。"]
    relations = {}
    for edge in result["edges"]:
        relation = (edge["source"], edge["kind"], edge["target"])
        confidence = edge.get("confidence")
        detail = (f"证据 {edge.get('evidence') or '未提供'}，"
                  f"置信度 {confidence if confidence is not None else '未提供'}")
        relations.setdefault(relation, []).append(detail)
    for (source, kind, target), details in relations.items():
        count = f" ×{len(details)}" if len(details) > 1 else ""
        lines.append(f"{source} --{kind}--> {target}{count}　" + " / ".join(details))
    for ref in result["references"]:
        status = "悬空" if ref["status"] == "dangling" else "歧义"
        lines.append(f"{status}引用　{ref['source']} · {ref['kind']} · {ref['target']}　{ref.get('category', '')}")
        if ref.get("candidates"):
            lines.append(f"候选　{ref['candidates']}")
    if result["truncated"]:
        lines.append("追溯结果已截断，可缩小深度或边类型。")
    if result["depth_limited"]:
        lines.append("所选深度以外仍有相邻边。")
    lines.extend(result["gaps"])
    return "\n".join(lines)


async def work(folder, case):
    evidence = case["evidence"]

    def record(item):
        key = f"E{len(evidence) + 1}"
        evidence[key] = item
        save(folder / "case.json", case)
        return key

    case["state"] = "investigating"
    save(folder / "case.json", case)
    try:
        async with asyncio.timeout(300):
            report = await investigate(case["question"], record)
        cited = set(re.findall(r"(?<![A-Za-z0-9])E[0-9]+(?![A-Za-z0-9])", report))
        observed = {k for k, v in evidence.items()
                    if v["source"] in {"evidence", "platform_query"} and "gap" not in v["result"]}
        if cited - evidence.keys() or not cited.intersection(observed):
            traces = [lineage_summary(k, v) for k, v in evidence.items()
                      if v["source"] == "trace_lineage" and (k in cited or not cited)]
            if traces and not cited - evidence.keys():
                report = "运行时根因证据不足。静态血缘观测如下。\n\n" + "\n\n".join(traces)
            else:
                report = "证据不足。未取得可引用的业务观测或报告引用无效。请根据取证记录核实原批次、查询口径及缺失来源。"
        case.update(state="finished", report=report)
    except TimeoutError:
        case.update(state="timed_out", report="调查预算已耗尽。已取得的证据见 evidence，根因尚未核实。")
    except Exception as exc:
        while isinstance(exc, BaseExceptionGroup):
            exc = exc.exceptions[0]
        case.update(state="error", report=f"取证或模型调用失败 ({type(exc).__name__})。请检查配置和服务连接。")
    save(folder / "case.json", case)


def main():
    parser = argparse.ArgumentParser(description="ETL 链路诊断")
    commands = parser.add_subparsers(dest="action", required=True)
    for command in ("run", "submit"):
        commands.add_parser(command).add_argument("question")
    for command in ("status", "_worker"):
        commands.add_parser(command).add_argument("id", type=UUID)
    commands.add_parser("inspect-kettle").add_argument("file", type=Path)
    args = parser.parse_args()
    if args.action == "inspect-kettle":
        from .kettle import log_sources
        print(json.dumps(log_sources(args.file), ensure_ascii=False, indent=2))
        return
    root = Path(os.getenv("ETL_CASES", "~/.etl-rca")).expanduser().resolve()
    if args.action in {"run", "submit"}:
        folder = root / str(uuid4())
        folder.mkdir(parents=True, mode=0o700)
        case = {"id": folder.name, "state": "queued", "question": args.question, "evidence": {}}
        save(folder / "case.json", case)
        if args.action == "submit":
            with (folder / "worker.log").open("w") as log:
                subprocess.Popen([sys.executable, "-m", "rca.etl", "_worker", folder.name],
                                 stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True)
            print(folder.name)
            return
    else:
        folder = root / str(args.id)
        if not (folder / "case.json").is_file():
            parser.error("没有这个调查编号")
        case = json.loads((folder / "case.json").read_text(encoding="utf8"))
    if args.action != "status":
        asyncio.run(work(folder, case))
    print(json.dumps(case, ensure_ascii=False, indent=2))
    if case["state"] == "error":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
