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

from .agent import CHAT_FIELDS, investigate
from .call_log import CallLog, error_fields
from .layers import layers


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


def preview(key, trace):
    lines = [f"{key} {trace['direction']}血缘"]
    lines.extend(f"第 {i} 层　{'、'.join(group)}" for i, group in enumerate(trace["layers"]))
    if trace["truncated"] or trace["depth_limited"]:
        lines.append("仅展示本次返回范围，存在截断或深度限制。")
    return "\n".join(lines)


async def work(folder, case, *, display=None, history=None):
    evidence = case["evidence"]
    log = CallLog(folder / "agent.jsonl")

    def record(item):
        key = f"E{len(evidence) + 1}"
        evidence[key] = item
        if display and history is not None:
            display(f"{key} · {item['source']} 已返回")
        result = item["result"]
        log.write("evidence.recorded", name=item["source"], evidence_id=key,
                  has_gap="gap" in result)
        if item["source"] == "trace_lineage" and result.get("status") == "ok":
            direction = "下游" if item["parameters"].get("direction") == "down" else "上游"
            trace = dict(direction=direction, layers=layers(result), truncated=result["truncated"],
                         depth_limited=result["depth_limited"])
            case.setdefault("lineage", {})[key] = trace
            if display:
                display(preview(key, trace))
        save(folder / "case.json", case)
        return key

    def progress(snapshot):
        previous = case.get("progress")
        if previous and previous["state"] == "collected":
            case.setdefault("previous_plans", []).append(previous)
        case["progress"] = snapshot
        save(folder / "case.json", case)
        node = snapshot["started"]
        if display and node:
            display(f"{snapshot['trace_id']} 正在核查第 {snapshot['running'][node]} 层　{node}")

    log.write("case.start")
    case["state"] = "investigating"
    save(folder / "case.json", case)
    try:
        async with asyncio.timeout(300):
            options = {} if history is None else {"history": history}
            report = await investigate(case["question"], record, progress=progress, log=log, **options)
        cited = set(re.findall(r"(?<![A-Za-z0-9])E[0-9]+(?![A-Za-z0-9])", report))
        observed = {k for k, v in evidence.items()
                    if v["source"] in {"evidence", "platform_query"} and "gap" not in v["result"]}
        if history is not None and (prompt := clarification(report)):
            case["state"] = "waiting_for_input"
            report = prompt
            for key, item in evidence.items():
                if item["source"] == "trace_lineage" and item["result"].get("status") == "ambiguous":
                    report = lineage_summary(key, item) + "\n" + report
        elif cited - evidence.keys() or not cited.intersection(observed):
            traces = [lineage_summary(k, v) for k, v in evidence.items()
                      if v["source"] == "trace_lineage" and (k in cited or not cited)]
            if traces and not cited - evidence.keys():
                report = "运行时根因证据不足。静态血缘观测如下。\n\n" + "\n\n".join(traces)
            else:
                report = "证据不足。未取得可引用的业务观测或报告引用无效。请根据取证记录核实原批次、查询口径及缺失来源。"
        if case["state"] == "investigating":
            case["state"] = "finished"
        case["report"] = report
    except TimeoutError:
        log.write("case.timeout")
        case.update(state="timed_out", report="调查预算已耗尽。已取得的证据见 evidence，根因尚未核实。")
    except asyncio.CancelledError:
        case.update(state="interrupted", report="调查已中断。")
        save(folder / "case.json", case)
        log.write("case.end", state=case["state"])
        raise
    except Exception as exc:
        fields = error_fields(exc)
        log.write("case.error", **fields)
        case.update(state="error", report=f"取证或模型调用失败 ({fields['error_type']})。请检查配置和服务连接。")
    sections = [preview(key, trace) for key, trace in case.get("lineage", {}).items()]
    if "progress" in case:
        latest = case["progress"]
        if latest["state"] == "checking":
            latest["state"] = "interrupted"
            latest["interrupted"] = latest.pop("running")
            latest["running"] = {}
        for index, plan in enumerate([*case.get("previous_plans", []), latest], 1):
            notes = []
            for row in plan["results"]:
                if "skipped_by" in row:
                    notes.append(f"跳过 {row['node']}，依据 {', '.join(row['skipped_by'])}，未直接查数")
                if "blocked_by" in row:
                    notes.append(f"阻塞 {row['node']}，缺少前置证据 {', '.join(row['blocked_by'])}")
            for a, b in plan.get("cycles", []):
                notes.append(f"追溯遇到循环，调度时忽略回边 {a} → {b}")
            if notes:
                sections.append(f"{plan['trace_id']} 第 {index} 次调度\n" + "\n".join(notes))
    case["report"] = "\n\n".join([*sections, case["report"]])
    save(folder / "case.json", case)
    log.write("case.end", state=case["state"])


def new_case(root, question):
    folder = root / str(uuid4())
    folder.mkdir(parents=True, mode=0o700)
    case = {"id": folder.name, "state": "queued", "question": question, "evidence": {}}
    save(folder / "case.json", case)
    return folder, case


def clarification(report):
    # Only render known fields so a question cannot bypass the evidence checks.
    prefix, sep, body = report.strip().rstrip("。").partition("：")
    fields = [field.strip() for field in body.split("、")]
    if prefix == "请补充" and sep and set(fields).issubset(CHAT_FIELDS):
        return "请补充" + "、".join(fields) + "。"


async def chat(root):
    print("Deep Agent · 你想排查什么问题？输入 /new 开始新调查，/exit 退出。")
    history = []
    previous = None
    while True:
        try:
            question = input("你 > ").strip()
        except EOFError:
            return
        if question == "/exit":
            return
        if question == "/new":
            history.clear()
            previous = None
            print("已开始新对话。")
            continue
        if not question:
            continue
        if not os.getenv("ETL_MODEL"):
            print("请先设置 ETL_MODEL 和 OPENAI_API_KEY，再重新启动对话。")
            return
        folder, case = new_case(root, question)
        if previous:
            case["previous_case"] = previous
        print(f"Deep Agent 正在调查 · {folder.name}", flush=True)
        print(f"调用日志 · {folder / 'agent.jsonl'}", flush=True)
        await work(folder, case, display=lambda text: print(text, flush=True), history=history)
        print(f"Deep Agent > {case['report']}")
        previous = folder.name
        history.extend([{"role": "user", "content": question},
                        {"role": "assistant", "content": case["report"]}])


def main():
    parser = argparse.ArgumentParser(description="ETL 链路诊断")
    commands = parser.add_subparsers(dest="action")
    commands.add_parser("chat", help="进入多轮对话（默认）")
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
    configured_root = os.getenv("ETL_CASES")
    project_root = Path(__file__).resolve().parents[2]
    root = Path(configured_root).expanduser().resolve() if configured_root else project_root / "logs" / "etl"
    if args.action in (None, "chat"):
        try:
            asyncio.run(chat(root))
        except KeyboardInterrupt:
            print()
        return
    if args.action in {"run", "submit"}:
        folder, case = new_case(root, args.question)
        if args.action == "submit":
            with (folder / "worker.log").open("w") as log:
                subprocess.Popen([sys.executable, "-m", "rca.etl", "_worker", folder.name],
                                 stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True)
            print(folder.name)
            return
    else:
        folder = root / str(args.id)
        if not configured_root and not (folder / "case.json").is_file():
            folder = Path("~/.etl-rca").expanduser() / str(args.id)
        if not (folder / "case.json").is_file():
            parser.error("没有这个调查编号")
        case = json.loads((folder / "case.json").read_text(encoding="utf8"))
    if args.action != "status":
        def display(text):
            print(text, file=sys.stderr, flush=True)

        asyncio.run(work(folder, case, display=display if args.action == "run" else None))
    print(json.dumps(case, ensure_ascii=False, indent=2))
    if case["state"] == "error":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
