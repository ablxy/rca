"""Exercise the investigation entry point with static graph and runtime evidence fixtures."""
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

from rca.etl.__main__ import work
from rca.etl.agent import investigate


def graph_fixture():
    # The job SQL cycle and parallel statements are adapted from the supplied CLI
    # example. All names, paths and remaining branches are synthetic.
    links = [
        ("entity:orders", "triggers", "job:load", "orders.json"),
        ("entity:orders", "entity_table", "table:mysql.orders", "orders.json"),
        ("entity:orders", "sync_doris", "table:ebi_ods.orders", "orders.json"),
        ("job:load", "runs", "trans:load", "load.kjb"),
        ("table:source.incoming", "reads", "trans:load", "load.ktr"),
        ("trans:load", "executes_job", "job:audit", "load.ktr"),
        ("trans:load", "writes", "table:ebi_ods.orders", "load.ktr"),
        ("table:ebi_ods.orders", "reads", "model:dws/summary", "summary.sql"),
        ("model:dws/summary", "writes", "table:ebi_dws.summary", "summary.sql"),
        ("table:ebi_dws.summary", "reads", "dataset:sales", "sales.sql"),
        ("share:dates", "includes", "dataset:sales", "sales.sql"),
        ("dataset:sales", "exports", "reportset:orders-report", "orders-report.json"),
        ("reportset:orders-report", "lang", "language:orders_zh", "orders_zh.properties"),
        ("table:ebi_dws.summary", "reads", "dataset:sales/plain", "plain.sql"),
        ("table:ebi_dws.summary", "reads", "dataset:sales/废弃/old", "old.sql"),
        ("table:source.stock", "reads", "job:balance_sql", "balance.kjb#entry-a"),
        ("table:source.stock", "reads", "job:balance_sql", "balance.kjb#entry-b"),
        ("job:balance_sql", "writes", "table:dw.balance", "balance.kjb#entry-a"),
        ("job:balance_sql", "writes", "table:dw.balance", "balance.kjb#entry-b"),
        ("table:dw.balance", "reads", "job:balance_sql", "balance.kjb#entry-c"),
    ]
    ids = {"dataset:finance/plain", "job:isolated"}
    edges = []
    for source, kind, target, evidence in links:
        ids.update([source, target])
        edges.append(dict(source=source, target=target, kind=kind, evidence=evidence, confidence="confirmed"))
    nodes = []
    for node in sorted(ids):
        kind, path = node.split(":", 1)
        nodes.append(dict(id=node, type=kind, name=path.split("/")[-1], path=f"{kind}/{path}"))
    return {"nodes": nodes, "edges": edges}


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
        if not observed:
            answer = AIMessage(content="", tool_calls=[dict(
                id="trace", name="trace_lineage", args=self.arguments)])
        else:
            chain = report_trace(observed[0])
            if self.collect_evidence and len(observed) == 1 and "table:ebi_dws.summary" in chain:
                answer = AIMessage(content="", tool_calls=[dict(id="batch", name="evidence",
                    args={"operation": "summary_batch", "parameters": {"batch": "B7"}})])
            else:
                if self.collect_evidence and len(observed) > 1:
                    item = observed[-1]
                    batch = item["result"]["data"]["summaryBatch"]
                    chain += f"\n{item['id']} {batch['id']} {batch['status']}，源头仍待核实"
                answer = AIMessage(content=chain)
        return ChatResult(generations=[ChatGeneration(message=answer)])


class LineageInvestigationTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.graph = Path(directory.name) / "lineage.json"
        self.graph.write_text(json.dumps(graph_fixture(), ensure_ascii=False), encoding="utf-8")
        self.references = self.graph.with_name("dangling-report.md")
        self.references.write_text(REFERENCE_REPORT, encoding="utf-8")
        self.enterContext(patch.dict(os.environ, {"ETL_LINEAGE_GRAPH": str(self.graph), "ETL_OPERATIONS": ""}))

    async def report(self, node, direction="up", *, collect_evidence=False, **filters):
        model = InvestigationModel(arguments=dict(node=node, direction=direction, **filters),
                                   collect_evidence=collect_evidence)
        records = []

        def record(item):
            records.append(item)
            return f"E{len(records)}"

        return await investigate(f"核查 {node} 的{direction}链路及 B7 批次", record, model)

    async def test_saved_case_only_reports_observed_lineage_without_runtime_evidence(self):
        async def investigate_case(question, record):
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
        self.assertNotIn("废弃", report)

    async def test_sql_job_cycle_keeps_parallel_reads_and_writes(self):
        report = await self.report("table:dw.balance", "up")
        for marker in ("entry-a", "entry-b"):
            self.assertIn(f"job:balance_sql --writes--> table:dw.balance (balance.kjb#{marker}", report)
            self.assertIn(f"table:source.stock --reads--> job:balance_sql (balance.kjb#{marker}", report)
        self.assertIn("table:dw.balance --reads--> job:balance_sql", report)
        report = await self.report("job:balance_sql", "down", kinds=["writes"])
        self.assertIn("job:balance_sql --writes--> table:dw.balance", report)
        self.assertNotIn("--reads-->", report)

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
        graph = graph_fixture()
        for i in range(600):
            node = f"dataset:consumer{i}"
            graph["nodes"].append(dict(id=node, type="dataset", name=f"consumer{i}", path=f"dataset/consumer{i}"))
            graph["edges"].append(dict(source="table:ebi_dws.summary", target=node, kind="reads",
                                       confidence="confirmed", evidence=f"consumer{i}.sql"))
        self.graph.write_text(json.dumps(graph), encoding="utf-8")
        report = await self.report("table:ebi_dws.summary", "down", depth=1)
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
        graph = graph_fixture()
        graph["dangling"] = []
        self.graph.write_text(json.dumps(graph), encoding="utf-8")
        self.references.write_text(REFERENCE_REPORT, encoding="utf-8")
        report = await self.report("entity:orders", "down", depth=1)
        self.assertIn("ambiguous options_dataset plain", report)
        self.assertNotIn("dangling query_dataset", report)
        self.assertNotIn("references incomplete", report)
