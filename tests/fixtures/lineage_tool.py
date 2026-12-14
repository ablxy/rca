"""Replay trace JSON for known CLI requests, without implementing graph traversal."""
import argparse
import json
import os
import sys
from pathlib import Path


parser = argparse.ArgumentParser()
parser.add_argument("command", choices=["trace"])
direction = parser.add_mutually_exclusive_group(required=True)
direction.add_argument("--up", dest="direction", action="store_const", const="up")
direction.add_argument("--down", dest="direction", action="store_const", const="down")
parser.add_argument("--format", choices=["json"], required=True)
parser.add_argument("--graph", type=Path, required=True)
parser.add_argument("--depth", type=int)
parser.add_argument("--kind", action="append", default=[])
parser.add_argument("node")
args = parser.parse_args()

if any(key.startswith(("ETL_MYSQL_", "ETL_GRAPHQL_")) for key in os.environ):
    sys.exit("Unexpected database credentials in trace environment")

request = [args.node, args.direction, args.depth, args.kind]
for case in json.loads(args.graph.read_text(encoding="utf-8")):
    if request == case["request"]:
        if "stderr" in case:
            sys.exit(case["stderr"])
        print(json.dumps(case["result"], ensure_ascii=False))
        sys.exit(case.get("exit_code", 0))
sys.exit("No trace fixture for this request")
