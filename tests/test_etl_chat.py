import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage

from rca.etl.__main__ import main


class ChatTest(unittest.TestCase):
    def test_default_chat_clarifies_runs_tool_and_resets(self):
        turns = []

        class Model(GenericFakeChatModel):
            def bind_tools(self, tools, **kwargs):
                return self

            def _generate(self, messages, *args, **kwargs):
                turns.append([m.text for m in messages if m.type in ("human", "ai")])
                return super()._generate(messages, *args, **kwargs)

        model = Model(messages=iter([
            "请补充：批次",
            AIMessage(content="", tool_calls=[dict(name="catalog", args={}, id="catalog")]),
            "请补充：业务日期",
            "请补充：批次，已确认故障",
        ]))
        output = io.StringIO()
        inputs = ["", "订单日报缺数", "B7", "/new", "核对库存", "/exit"]
        with tempfile.TemporaryDirectory() as tmp, redirect_stdout(output), \
                patch.dict(os.environ, ETL_CASES=tmp, ETL_MODEL="test"), \
                patch("sys.argv", ["rca.etl"]), patch("builtins.input", side_effect=inputs), \
                patch("langchain_openai.ChatOpenAI", return_value=model):
            main()
            cases = {c["question"]: c for c in (
                json.loads(path.read_text()) for path in Path(tmp).glob("*/case.json"))}
        self.assertEqual(turns[1], ["订单日报缺数", "请补充批次。", "B7"])
        self.assertEqual(turns[-1], ["核对库存"])
        self.assertEqual(cases["B7"]["previous_case"], cases["订单日报缺数"]["id"])
        self.assertEqual(cases["B7"]["state"], "waiting_for_input")
        self.assertEqual(cases["B7"]["evidence"]["E1"]["source"], "catalog")
        self.assertNotIn("previous_case", cases["核对库存"])
        self.assertIn("请补充业务日期。", output.getvalue())
        self.assertNotIn("已确认故障", output.getvalue())
