"""Exercise the investigation entry point with CLI trace and runtime evidence fixtures."""
import asyncio
import json
import os
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from mcp.client.stdio import get_default_environment

from rca.etl.__main__ import work
from rca.etl.agent import investigate
from rca.etl.server import trace_lineage


def trace_result(root, links=(), **metadata):
    ids = {root}
    edges = []
    for source, kind, target, evidence in links:
        ids.update([source, target])
        edges.append(dict(source=source, target=target, kind=kind, evidence=evidence, confidence="confirmed"))
    nodes = []
    for node in sorted(ids):
        kind, path = node.split(":", 1)
        nodes.append(dict(id=node, type=kind, name=path.split("/")[-1], path=f"{kind}/{path}"))
    return dict(root=root, nodes=nodes, edges=edges, **metadata)


def trace_fixtures():
    # Synthetic responses for the documented CLI. The cycle and parallel statements
    # are adapted from the supplied job trace. The adapter never sees a full graph.
    entity = [
        ("entity:orders", "triggers", "job:load", "orders.json"),
        ("entity:orders", "entity_table", "table:mysql.orders", "orders.json"),
        ("entity:orders", "sync_doris", "table:ebi_ods.orders", "orders.json"),
    ]
    job = ("job:load", "runs", "trans:load", "load.kjb")
    output = ("trans:load", "writes", "table:ebi_ods.orders", "load.ktr")
    model = [
        ("table:ebi_ods.orders", "reads", "model:dws/summary", "summary.sql"),
        ("model:dws/summary", "writes", "table:ebi_dws.summary", "summary.sql"),
    ]
    sales = ("table:ebi_dws.summary", "reads", "dataset:sales", "sales.sql")
    export = ("dataset:sales", "exports", "reportset:orders-report", "orders-report.json")
    language = ("reportset:orders-report", "lang", "language:orders_zh", "orders_zh.properties")
    plain = ("table:ebi_dws.summary", "reads", "dataset:sales/plain", "plain.sql")
    upstream = [
        export, sales, ("share:dates", "includes", "dataset:sales", "sales.sql"),
        *reversed(model), output, job, ("table:source.incoming", "reads", "trans:load", "load.ktr"),
        entity[0], entity[2],
    ]
    downstream = [
        *entity, job, output, ("trans:load", "executes_job", "job:audit", "load.ktr"),
        *model, sales, plain, ("table:ebi_dws.summary", "reads", "dataset:sales/废弃/old", "old.sql"),
        export, language,
    ]
    writes = [
        ("job:balance_sql", "writes", "table:dw.balance", "balance.kjb#entry-a"),
        ("job:balance_sql", "writes", "table:dw.balance", "balance.kjb#entry-b"),
    ]
    sql = [
        *writes,
        ("table:source.stock", "reads", "job:balance_sql", "balance.kjb#entry-a"),
        ("table:source.stock", "reads", "job:balance_sql", "balance.kjb#entry-b"),
        ("table:dw.balance", "reads", "job:balance_sql", "balance.kjb#entry-c"),
    ]
    return [
        dict(request=["orders-report", "up", 1, []], result=trace_result("reportset:orders-report", [export])),
        dict(request=["orders-report", "up", 12, []], result=trace_result("reportset:orders-report", upstream)),
        dict(request=["language:orders_zh", "up", 1, []], result=trace_result("language:orders_zh", [language])),
        dict(request=["dataset:sales/plain", "up", 1, []], result=trace_result("dataset:sales/plain", [plain])),
        dict(request=["entity:orders", "down", 12, []], result=trace_result("entity:orders", downstream)),
        dict(request=["entity:orders", "down", 1, []], result=trace_result("entity:orders", entity)),
        dict(request=["table:dw.balance", "up", None, []], result=trace_result("table:dw.balance", sql)),
        dict(request=["job:balance_sql", "down", None, ["writes"]], result=trace_result("job:balance_sql", writes)),
        dict(request=["job:isolated", "up", None, []], result=trace_result("job:isolated")),
        dict(request=["plain", "up", None, []], exit_code=2,
             result={"status": "ambiguous", "candidates": ["dataset:finance/plain", "dataset:sales/plain"]}),
        dict(request=["missing", "up", None, []], stderr="未找到节点 missing"),
    ]


# The producer documentation puts unresolved references in a sibling report.
# This table layout is a synthetic fixture pending an original scan artifact.
REFERENCE_REPORT = """## 悬空引用

| 来源节点 | 关系类型 | 目标 | 分类 |
| --- | --- | --- | --- |
| entity:orders | query_dataset | obsolete | 配置残留 |
| entity:orders | triggers | offsite | 外部部署作业 |

## 歧义引用

| 来源节点 | 关系类型 | 目标 | 候选节点 |
| --- | --- | --- | --- |
| entity:orders | options_dataset | plain | dataset:finance/plain, dataset:sales/plain |
"""


def report_trace(item):
    result = item["result"]
    lines = [f"{item['id']} {result.get('status', '工具缺口')}"]
    if "gap" in result:
        lines.append(result["gap"])
    lines.extend(result.get("candidates", []))
    lines.extend(n["id"] for n in result.get("nodes", []))
    for edge in result.get("edges", []):
        lines.append(f"{edge['source']} --{edge['kind']}--> {edge['target']} "
                     f"({edge.get('evidence')}, {edge.get('confidence')})")
    for ref in result.get("references", []):
        lines.append(f"{ref['status']} {ref['kind']} {ref['target']} {ref.get('category', '')}")
    lines.extend(result.get("gaps", []))
    if result.get("truncated"):
        lines.append("仅覆盖部分链路")
    return "\n".join(lines)


class InvestigationModel(BaseChatModel):
    """Choose fixed tool inputs and write the final report from observed tool messages."""

    arguments: dict
    collect_evidence: bool = False

    @property
    def _llm_type(self):
        return "fixture-investigator"

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        observed = [json.loads(m.text) for m in messages if isinstance(m, ToolMessage)]
        worker = next(m.text for m in messages if m.type == "human").startswith("{")
        batch_call = dict(id="batch", name="evidence",
                          args={"operation": "summary_batch", "parameters": {"batch": "B7"}})
        if not observed:
            action = batch_call if worker else dict(id="trace", name="trace_lineage", args=self.arguments)
            answer = AIMessage(content="", tool_calls=[action])
        elif worker:
            item = observed[0]
            batch = item["result"]["data"]["summaryBatch"]
            answer = AIMessage(content=f"{item['id']} {batch['id']} {batch['status']}，源头仍待核实")
        elif self.collect_evidence and len(observed) == 1:
            # Attempt a direct business query after a successful trace.
            answer = AIMessage(content="", tool_calls=[batch_call])
        elif self.collect_evidence and len(observed) == 2:
            if "check_layers" not in observed[1].get("gap", ""):
                answer = AIMessage(content="direct query bypassed dispatch")
            else:
                answer = AIMessage(content="", tool_calls=[dict(id="dispatch", name="check_layers",
                    args={"trace_id": "E1", "checks": {"table:ebi_dws.summary": "查询原批次"}})])
        else:
            chain = report_trace(observed[0])
            if self.collect_evidence:
                chain += "\n" + observed[-1]["results"][0]["summary"]
            answer = AIMessage(content=chain)
        return ChatResult(generations=[ChatGeneration(message=answer)])


class LineageInvestigationTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.graph = Path(directory.name) / "扫描 结果.json"
        self.graph.write_text(json.dumps(trace_fixtures(), ensure_ascii=False), encoding="utf-8")
        self.references = self.graph.with_name("dangling-report.md")
        self.references.write_text(REFERENCE_REPORT, encoding="utf-8")
        self.enterContext(patch.dict(os.environ, {
            "ETL_LINEAGE_GRAPH": str(self.graph), "ETL_LINEAGE_PYTHON": "", "ETL_OPERATIONS": "",
            "PYTHONPATH": str(Path(__file__).resolve().parent / "fixtures"),
            "ETL_MYSQL_PASSWORD": "fixture-only",
        }))

    async def report(self, node, direction="up", *, collect_evidence=False, **filters):
        model = InvestigationModel(arguments=dict(node=node, direction=direction, **filters),
                                   collect_evidence=collect_evidence)
        records = []

        def record(item):
            records.append(item)
            return f"E{len(records)}"

        return await investigate(f"核查 {node} 的{direction}链路及 B7 批次", record, model)

    async def test_bfs_distances_use_visible_directed_edges(self):
        result = await trace_lineage("table:dw.balance")
        self.assertEqual({n["id"]: n["bfs_depth"] for n in result["nodes"]},
                         {"table:dw.balance": 0, "job:balance_sql": 1, "table:source.stock": 2})
        self.assertEqual(len(result["edges"]), 5)
        result = await trace_lineage("entity:orders", "down", 12)
        depths = {n["id"]: n["bfs_depth"] for n in result["nodes"]}
        self.assertEqual(depths["table:ebi_ods.orders"], 1)
        self.assertEqual(depths["trans:load"], 2)
        self.assertNotIn("dataset:sales/废弃/old", depths)

    async def test_fast_branch_continues_before_unrelated_slow_node(self):
        started, finished = [], []
        snapshots, output, inputs = [], [], []
        path = self.graph.parent / "case.json"
        ready = asyncio.Event()
        next_started = asyncio.Event()
        tasks = {"trans:load": "核对转换", "table:mysql.orders": "核对订单", "job:load": "核对作业"}

        class LayerModel(InvestigationModel):
            async def _agenerate(self, messages, **kwargs):
                request = next(m.text for m in messages if m.type == "human")
                observed = [m for m in messages if isinstance(m, ToolMessage)]
                if request == "检查 B7":
                    if not observed:
                        name, args = "trace_lineage", self.arguments
                    elif len(observed) == 1:
                        name, args = "check_layers", {"trace_id": "E1", "checks": tasks}
                    else:
                        return ChatResult(generations=[ChatGeneration(message=AIMessage(content=observed[-1].text))])
                else:
                    job = json.loads(request)
                    node = job["node"]
                    if not observed:
                        inputs.append(job)
                        snapshots.append(json.loads(path.read_text(encoding="utf8")))
                        started.append((node, list(finished)))
                        if len(started) == 2:
                            ready.set()
                        await asyncio.wait_for(ready.wait(), timeout=3)
                        if node == "table:mysql.orders":
                            await asyncio.wait_for(next_started.wait(), timeout=2)
                        if node == "trans:load":
                            next_started.set()
                        name, args = "evidence", {"operation": "missing", "parameters": {}}
                    else:
                        finished.append(node)
                        msg = AIMessage(content=f"{node} 缺口 {json.loads(observed[-1].text)['id']}")
                        return ChatResult(generations=[ChatGeneration(message=msg)])
                msg = AIMessage(content="", tool_calls=[dict(name=name, args=args, id=name)])
                return ChatResult(generations=[ChatGeneration(message=msg)])

        model = LayerModel(arguments={"node": "entity:orders", "direction": "down", "depth": 12})
        async def investigate_case(question, record, **options):
            return await investigate(question, record, model, **options)

        case = {"question": "检查 B7", "evidence": {}}
        with patch("rca.etl.__main__.investigate", new=investigate_case):
            await work(self.graph.parent, case, display=output.append)
        items = list(case["evidence"].values())
        report = case["report"]
        self.assertIn("第 1 层", output[0])
        self.assertIn("language:orders_zh", output[0])
        self.assertIn("正在核查第 1 层", output[1])
        self.assertEqual(snapshots[0]["lineage"]["E1"]["layers"][2], ["trans:load", "model:dws/summary"])
        self.assertEqual(len(started), 3, report)
        self.assertCountEqual(started[:2], [("job:load", []), ("table:mysql.orders", [])])
        self.assertEqual(started[2], ("trans:load", ["job:load"]))
        self.assertCountEqual(finished, tasks)
        self.assertEqual([r["node"] for r in inputs[2]["previous"]], ["job:load"])
        self.assertCountEqual(snapshots[2]["progress"]["running"], ["trans:load", "table:mysql.orders"])
        self.assertEqual(case["progress"]["state"], "collected")
        self.assertCountEqual(case["progress"]["completed"], tasks)
        self.assertIn("第 1 层", report)
        self.assertEqual(items[0]["source"], "trace_lineage")
        self.assertEqual({item["node"]: item["layer"] for item in items[1:]},
                         {"job:load": 1, "trans:load": 2, "table:mysql.orders": 1})

    async def test_saved_case_only_reports_observed_lineage_without_runtime_evidence(self):
        async def investigate_case(question, record, **options):
            model = InvestigationModel(arguments={"node": "orders-report", "depth": 1})
            report = await investigate(question, record, model)
            return report + "\n已确认该批次作业失败"

        with patch("rca.etl.__main__.investigate", new=investigate_case):
            for location in (str(self.graph), ""):
                with self.subTest(location=location), patch.dict(os.environ, {"ETL_LINEAGE_GRAPH": location}):
                    folder = self.graph.parent
                    await work(folder, {"question": "核查报表的来源", "evidence": {}})
                    case = json.loads((folder / "case.json").read_text(encoding="utf-8"))
                    self.assertEqual(case["state"], "finished")
                    self.assertIn("E1", case["report"])
                    self.assertNotIn("已确认该批次作业失败", case["report"])
                    if location:
                        self.assertIn("dataset:sales --exports--> reportset:orders-report", case["report"])
                        self.assertIn("运行时根因证据不足", case["report"])
                    else:
                        self.assertIn("ETL_LINEAGE_GRAPH", case["report"])

    async def test_direct_query_after_trace_is_redirected_to_dispatch(self):
        from langchain_core.language_models.fake_chat_models import GenericFakeChatModel

        class ScriptedModel(GenericFakeChatModel):
            def bind_tools(self, tools, **kwargs):
                return self

        calls = [("trace_lineage", {"node": "orders-report", "depth": 1}),
                 ("evidence", {"operation": "summary_batch", "parameters": {"batch": "B7"}}),
                 ("platform_query", {"document": "{orders}", "variables": {}})]
        steps = [AIMessage(content="", tool_calls=[dict(name=n, args=a, id=n)]) for n, a in calls]
        steps[0].tool_calls.append(dict(name="evidence", args=calls[1][1], id="early", type="tool_call"))
        items = []
        await investigate("检查 B7", lambda item: items.append(item) or f"E{len(items)}",
                          ScriptedModel(messages=iter([*steps, "E1"])))
        self.assertEqual([i["source"] for i in items], ["trace_lineage"])

    async def test_report_to_source_and_batch_evidence(self):
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                batch = body["variables"]["batch"]
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps({"data": {"summaryBatch": {"id": batch, "status": "partial"}}}).encode())

        op = {"summary_batch": {"source": "graphql", "parameters": ["batch"], "description": "Summary load",
                                "statement": "query Summary($batch: ID!){summaryBatch(id:$batch){id status}}"}}
        cfg = self.graph.with_name("operations.json")
        cfg.write_text(json.dumps(op), encoding="utf-8")
        local_env = {**get_default_environment(), "NO_PROXY": "127.0.0.1"}
        self.enterContext(patch("mcp.client.stdio.get_default_environment", return_value=local_env))
        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                with patch.dict(os.environ, {"ETL_GRAPHQL_URL": f"http://127.0.0.1:{server.server_port}",
                                             "ETL_OPERATIONS": str(cfg)}):
                    report = await self.report("orders-report", collect_evidence=True, depth=12)
            finally:
                server.shutdown()
        self.assertIn("E1 ok", report)
        self.assertIn("E2 B7 partial，源头仍待核实", report)
        self.assertIn("dataset:sales --exports--> reportset:orders-report (orders-report.json, confirmed)", report)
        self.assertIn("share:dates --includes--> dataset:sales", report)
        self.assertIn("table:ebi_dws.summary --reads--> dataset:sales", report)
        self.assertIn("table:source.incoming --reads--> trans:load", report)
        self.assertNotIn("language:", report)

    async def test_language_upstream_and_live_dataset_without_includes(self):
        report = await self.report("language:orders_zh", depth=1)
        self.assertIn("reportset:orders-report --lang--> language:orders_zh", report)
        self.assertNotIn("dataset:", report)
        report = await self.report("dataset:sales/plain", depth=1)
        self.assertIn("table:ebi_dws.summary --reads--> dataset:sales/plain", report)
        self.assertNotIn("includes", report)

    async def test_entity_downstream_and_unresolved_references(self):
        report = await self.report("entity:orders", "down", depth=12)
        for segment in (
            "entity:orders --triggers--> job:load", "job:load --runs--> trans:load",
            "trans:load --executes_job--> job:audit", "trans:load --writes--> table:ebi_ods.orders",
            "entity:orders --entity_table--> table:mysql.orders", "entity:orders --sync_doris--> table:ebi_ods.orders",
            "table:ebi_ods.orders --reads--> model:dws/summary", "model:dws/summary --writes--> table:ebi_dws.summary",
            "dataset:sales --exports--> reportset:orders-report", "dangling query_dataset obsolete 配置残留",
            "dangling triggers offsite 外部部署作业", "ambiguous options_dataset plain",
        ):
            self.assertIn(segment, report)
        self.assertNotIn("--query_dataset-->", report)
        self.assertNotIn("dataset:sales/废弃/old", report)
        self.assertIn("已排除废弃目录", report)

    async def test_sql_job_cycle_keeps_parallel_reads_and_writes(self):
        report = await self.report("table:dw.balance", "up")
        for marker in ("entry-a", "entry-b"):
            self.assertIn(f"job:balance_sql --writes--> table:dw.balance (balance.kjb#{marker}", report)
            self.assertIn(f"table:source.stock --reads--> job:balance_sql (balance.kjb#{marker}", report)
        self.assertIn("table:dw.balance --reads--> job:balance_sql", report)
        report = await self.report("job:balance_sql", "down", kinds=["writes"])
        self.assertIn("job:balance_sql --writes--> table:dw.balance", report)
        self.assertNotIn("--reads-->", report)

    async def test_saved_case_groups_parallel_edges_and_retains_their_evidence(self):
        async def investigate_case(question, record, **options):
            model = InvestigationModel(arguments={"node": "table:dw.balance"})
            return await investigate(question, record, model)

        case = {"question": "核查结存表上游作业", "evidence": {}}
        with patch("rca.etl.__main__.investigate", new=investigate_case):
            await work(self.graph.parent, case)
        report = case["report"]
        self.assertIn("job:balance_sql --writes--> table:dw.balance ×2", report)
        self.assertIn("table:source.stock --reads--> job:balance_sql ×2", report)
        self.assertIn("table:dw.balance --reads--> job:balance_sql", report)
        for marker in ("entry-a", "entry-b", "entry-c"):
            self.assertIn(f"balance.kjb#{marker}", report)

    async def test_disambiguation_missing_node_and_isolated_node(self):
        report = await self.report("plain")
        self.assertIn("E1 ambiguous", report)
        self.assertIn("dataset:finance/plain", report)
        self.assertIn("dataset:sales/plain", report)
        self.assertIn("E1 not_found", await self.report("missing"))
        report = await self.report("job:isolated")
        self.assertIn("E1 ok", report)
        self.assertIn("job:isolated", report)
        self.assertNotIn("-->", report)

    async def test_missing_reference_report_leaves_an_evidence_gap(self):
        self.references.unlink()
        report = await self.report("entity:orders", "down", depth=1)
        self.assertIn("entity:orders --triggers--> job:load", report)
        self.assertIn("dangling-report.md", report)
        self.assertNotIn("--query_dataset-->", report)

    async def test_wide_fanout_returns_partial_report(self):
        root = "table:ebi_dws.summary"
        links = [(root, "reads", f"dataset:consumer{i}", f"consumer{i}.sql") for i in range(600)]
        cases = [dict(request=[root, "down", 1, []], result=trace_result(root, links))]
        self.graph.write_text(json.dumps(cases), encoding="utf-8")
        report = await self.report(root, "down", depth=1)
        self.assertIn("仅覆盖部分链路", report)
        self.assertIn("--reads-->", report)
        self.assertLess(report.count("--reads-->"), 600)

    async def test_partial_reference_classifications(self):
        # One recognized table does not establish coverage for the other section.
        self.references.write_text(REFERENCE_REPORT.split("## 歧义引用")[0] +
                                   "## 歧义引用\n\n见外部分类记录。\n", encoding="utf-8")
        report = await self.report("entity:orders", "down", depth=1)
        self.assertIn("dangling query_dataset obsolete", report)
        self.assertIn("ambiguous references incomplete", report)

        # An inline category overrides only that category in the sibling report.
        cases = trace_fixtures()
        for case in cases:
            if case["request"][0] == "entity:orders":
                case["result"]["dangling"] = []
        self.graph.write_text(json.dumps(cases), encoding="utf-8")
        self.references.write_text(REFERENCE_REPORT, encoding="utf-8")
        report = await self.report("entity:orders", "down", depth=1)
        self.assertIn("ambiguous options_dataset plain", report)
        self.assertNotIn("dangling query_dataset", report)
        self.assertNotIn("references incomplete", report)

    async def test_cli_owns_lookup_and_repeated_kind_selection(self):
        alias = "--graph"
        links = [("job:同步", "writes", "table:dw.total", "同步.kjb")]
        cases = [dict(request=[alias, "down", 2, ["runs", "writes"]],
                      result=trace_result("job:同步", links))]
        self.graph.write_text(json.dumps(cases), encoding="utf-8")
        report = await self.report(alias, "down", depth=2, kinds=["runs", "writes"])
        self.assertIn("job:同步 --writes--> table:dw.total", report)

    async def test_cli_errors_are_evidence_gaps(self):
        with patch.dict(os.environ, {"ETL_LINEAGE_PYTHON": str(self.graph.parent / "missing-python")}):
            self.assertIn("ETL_LINEAGE_PYTHON", await self.report("orders-report", depth=1))
        cases = [dict(request=["orders-report", "up", 1, []], result={"edges": []}),
                 dict(request=["unknown", "up", None, []], stderr="internal failure: secret contents")]
        self.graph.write_text(json.dumps(cases), encoding="utf-8")
        self.assertIn("unavailable", await self.report("orders-report", depth=1))
        report = await self.report("unknown")
        self.assertIn("unavailable", report)
        self.assertNotIn("secret contents", report)
