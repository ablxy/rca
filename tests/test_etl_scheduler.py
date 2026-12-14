"""Exercise the scheduler with real LangChain workers and synthetic read-only operations."""
import asyncio
import unittest

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import StructuredTool

from rca.etl.layers import run_checks


class Reader(BaseChatModel):
    @property
    def _llm_type(self):
        return "reader"

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        if isinstance(messages[-1], ToolMessage):
            msg = AIMessage(content=messages[-1].text)
        else:
            msg = AIMessage(content="", tool_calls=[dict(name="read", args={}, id="q")])
        return ChatResult(generations=[ChatGeneration(message=msg)])


def upstream(*groups, links):
    return dict(root=groups[0][0], nodes=[dict(id=n, bfs_depth=i) for i, group in enumerate(groups) for n in group],
                edges=[dict(source=b, target=a, kind="reads") for a, b in links])


class ScheduleTest(unittest.IsolatedAsyncioTestCase):
    async def schedule(self, graph, nodes, **kwargs):
        self.reads = []
        self.snapshots = []
        self.active = self.peak = 0

        def tools(scope, observations=None):
            async def read() -> str:
                """Read the requested node."""
                self.active += 1
                self.peak = max(self.peak, self.active)
                await asyncio.sleep(0)
                self.active -= 1
                node = scope["node"]
                self.reads.append(node)
                key = f"E{len(self.reads) + 1}"
                if observations is not None:
                    observations[key] = self.records.get(node, {"rows": [{"id": node}]})
                return f"{key} {node}"

            return [StructuredTool.from_function(coroutine=read)]

        return await run_checks(Reader(), tools, "B7 缺数", "E1", graph, dict.fromkeys(nodes, "核对"),
                                self.snapshots.append, **kwargs)

    async def test_prune_private_path_but_not_shared_source(self):
        graph = upstream(["report"], ["orders", "refunds"], ["config", "private"], ["shared"],
                         links=[("report", "orders"), ("report", "refunds"), ("orders", "private"),
                                ("orders", "config"), ("config", "shared"), ("refunds", "shared")])
        self.records = {"orders": {"branch_match": {"node": "orders", "batch": "B7", "comparison": "keys"}},
                        "refunds": {"gap": "missing history"}}
        result = await self.schedule(graph, ["orders", "refunds", "private", "shared"],
                                     batch="B7", comparison="keys")
        self.assertCountEqual(self.reads[:2], ["orders", "refunds"])
        self.assertEqual(self.reads[2:], ["shared"])
        self.assertEqual(self.snapshots[-1]["dependencies"]["shared"], ["orders", "refunds"])
        outcomes = {item["node"]: item for item in result["results"]}
        self.assertEqual(outcomes["private"]["skipped_by"], [f"E{2+self.reads.index('orders')}"])
        self.assertNotIn("skipped_by", outcomes["shared"])

    async def test_runtime_dependency_holds_sibling_and_rejects_cycles(self):
        graph = upstream(["root"], ["steps", "run"], links=[("root", "steps"), ("root", "run")])
        self.records = {}
        nodes = ["run", "steps"]
        await self.schedule(graph, nodes, requires={"steps": ["run"]})
        self.assertEqual(self.reads, nodes)
        self.records = {"run": {"rows": []}}
        result = await self.schedule(graph, nodes, requires={"steps": ["run"]})
        self.assertEqual(self.reads, ["run"])
        self.assertEqual(result["results"][-1]["blocked_by"], ["run"])
        result = await self.schedule(graph, nodes, requires={"steps": ["run"], "run": ["steps"]})
        self.assertIn("gap", result)
        self.assertEqual(self.reads, [])

    async def test_revisiting_a_node_does_not_deadlock_or_hide_shared_work(self):
        graph = upstream(["root"], ["orders", "other"], ["source"],
                         links=[("root", "orders"), ("root", "other"), ("orders", "source"),
                                ("source", "orders"), ("orders", "source")])
        self.records = {"orders": {"branch_match": {"node": "orders", "batch": "B7", "comparison": "keys"}}}
        async with asyncio.timeout(3):
            result = await self.schedule(graph, ["orders", "source"], batch="B7", comparison="keys")
        self.assertEqual(self.reads, ["orders", "source"])
        self.assertEqual(result["cycles"], [["source", "orders"]])

    async def test_unchecked_path_or_incomplete_trace_keeps_the_source(self):
        graph = upstream(["root"], ["orders", "other"], ["source"],
                         links=[("root", "orders"), ("root", "other"), ("orders", "source"), ("other", "source")])
        self.records = {"orders": {"branch_match": {"node": "orders", "batch": "B7", "comparison": "keys"}}}
        await self.schedule(graph, ["orders", "source"], batch="B7", comparison="keys")
        self.assertEqual(self.reads, ["orders", "source"])
        graph["edges"].pop()
        graph["truncated"] = True
        await self.schedule(graph, ["orders", "source"], batch="B7", comparison="keys")
        self.assertEqual(self.reads, ["orders", "source"])

    async def test_wide_plan_limits_active_workers(self):
        self.records = {}
        names = [f"node{i}" for i in range(8)]
        graph = upstream(["root"], names, links=[("root", n) for n in names])
        await self.schedule(graph, names)
        self.assertEqual(max(len(s["running"]) for s in self.snapshots), 4)
        self.assertLessEqual(self.peak, 4)
        self.assertCountEqual(self.reads, names)
