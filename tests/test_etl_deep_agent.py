import json
import os
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage
from mcp.client.stdio import get_default_environment

from rca.etl.agent import investigate
from rca.etl.server import evidence


class ScriptedModel(GenericFakeChatModel):
    def bind_tools(self, tools, **kwargs):
        return self


class BridgeTest(unittest.IsolatedAsyncioTestCase):
    async def test_agent_reaches_graphql_through_stdio(self):
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                requests.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b'{"data":{"rpaRun":{"id":"B7","status":"finished"}}}')

        http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=http.serve_forever, daemon=True).start()
        self.addCleanup(http.server_close)
        self.addCleanup(http.shutdown)
        cfg = Path(__file__).resolve().parents[1] / "rca/etl/operations.example.json"
        env = {"ETL_OPERATIONS": str(cfg), "ETL_GRAPHQL_URL": f"http://127.0.0.1:{http.server_port}"}
        calls = [("catalog", {}), ("evidence", {"operation": "rpa_batch", "parameters": {"batch": "B7"}})]
        messages = [AIMessage(content="", tool_calls=[dict(name=n, args=a, id=str(i))])
                    for i, (n, a) in enumerate(calls)]
        items = []

        def record(item):
            items.append(item)
            return f"E{len(items)}"

        # A system HTTP proxy must not receive requests for the loopback fixture.
        local_env = {**get_default_environment(), "NO_PROXY": "127.0.0.1"}
        with patch.dict(os.environ, env), patch("mcp.client.stdio.get_default_environment", return_value=local_env):
            report = await investigate("核对 B7", record, ScriptedModel(messages=iter([*messages, "E2"])))
        self.assertEqual(report, "E2")
        self.assertEqual(requests[0]["variables"], {"batch": "B7"})
        self.assertEqual(items[1]["result"]["data"]["rpaRun"]["id"], "B7")

    async def test_unconfigured_operation_returns_gap(self):
        with patch.dict(os.environ, {"ETL_OPERATIONS": ""}):
            self.assertIn("gap", await evidence("restart", {}))

    async def test_schema_driven_queries_enforce_scope_before_network(self):
        from unittest.mock import AsyncMock
        from rca.etl import server

        query = "query Inspect($batch: ID!){rpaRun(batchId:$batch){id status}}"
        with patch.object(server, "operations", return_value={"_graphql_roots": {"rpaRun": ["batchId"]}}), \
             patch.object(server, "graphql", new_callable=AsyncMock) as backend:
            for invalid in (query.replace("query", "mutation"), query.replace("rpaRun", "allRuns"),
                            "{rpaRun{id}}", "{rpaRun(batchId:null){id}}"):
                with self.assertRaises(ValueError):
                    await server.platform_query(invalid, {"batch": "B7"})
            backend.assert_not_called()
            await server.platform_query(query, {"batch": "B7"})
            backend.assert_awaited_once_with(query, {"batch": "B7"}, "Inspect")

    async def test_kettle_no_history_is_empty_observation(self):
        from unittest.mock import MagicMock
        from rca.etl import server
        cfg = Path(__file__).resolve().parents[1] / "rca/etl/operations.example.json"
        conn = MagicMock()
        cursor = conn.__enter__.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchmany.return_value = []
        env = dict(ETL_OPERATIONS=str(cfg), ETL_MYSQL_HOST="mock", ETL_MYSQL_DATABASE="dw",
                   ETL_MYSQL_USER="reader", ETL_MYSQL_PASSWORD="mock")
        params = {"name": "orders", "from_time": "2026-12-01", "until_time": "2026-12-02"}
        with patch.dict(os.environ, env), patch("pymysql.connect", return_value=conn):
            result = await server.evidence("kettle_job", params)
        self.assertEqual(result, {"rows": [], "truncated": False})
        self.assertIn("ID_JOB", cursor.execute.call_args.args[0])
        self.assertEqual(cursor.execute.call_args.args[1], params)

    async def test_unknown_reference_cannot_close_case(self):
        import tempfile
        from unittest.mock import AsyncMock
        from rca.etl.__main__ import work
        case = {"question": "查 B7", "evidence": {"E1": {"source": "evidence", "result": {"rows": []}}}}
        with tempfile.TemporaryDirectory() as tmp, patch("rca.etl.__main__.investigate",
                new=AsyncMock(return_value="已确认原因，见 E9")):
            await work(Path(tmp), case)
        self.assertIn("证据不足", case["report"])

    async def test_only_registered_complete_comparison_can_close_branch(self):
        from unittest.mock import AsyncMock
        from rca.etl import server

        scope = dict(batch="B7", comparison="keys", node="orders")
        spec = dict(source="graphql", parameters=list(scope), statement="query Compare { check { node } }")
        row = dict(**scope, complete=True, mismatch_count=0)
        with patch.object(server, "operations", return_value={"compare": spec}), \
                patch.object(server, "graphql", new_callable=AsyncMock) as backend:
            backend.return_value = {"data": {"check": row}}
            self.assertNotIn("branch_match", await evidence("compare", scope))
            spec["branch_check"] = True
            self.assertEqual((await evidence("compare", scope))["branch_match"], scope)
            for change in ({"batch": "B8"}, {"comparison": "amount"}, {"complete": False},
                           {"mismatch_count": 1}, {"mismatch_count": False}, {"node": "other"}):
                backend.return_value = {"data": {"check": {**row, **change}}}
                self.assertNotIn("branch_match", await evidence("compare", scope))

    async def test_final_report_preserves_skips_and_blocks_across_plans(self):
        import tempfile
        from rca.etl.__main__ import work

        async def investigation(question, record, *, progress):
            ref = record({"source": "evidence", "result": {"rows": [{"mismatch_count": 0}]}})
            for row in ({"node": "private", "skipped_by": [ref]}, {"node": "steps", "blocked_by": ["run"]}):
                progress({"trace_id": "T", "started": None, "state": "collected", "results": [row]})
            return f"仅订单分支核对完成 {ref}"

        case = {"question": "查数", "evidence": {}}
        with tempfile.TemporaryDirectory() as tmp, patch("rca.etl.__main__.investigate", new=investigation):
            await work(Path(tmp), case)
        self.assertIn("跳过 private", case["report"])
        self.assertIn("依据 E1", case["report"])
        self.assertIn("阻塞 steps", case["report"])
        self.assertIn("run", case["report"])
