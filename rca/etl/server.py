"""Read-only diagnostics exposed through MCP over stdio."""
import asyncio
import json
import os
import re
from pathlib import Path
from typing import Literal

import httpx
from graphql import (FieldNode, OperationDefinitionNode, OperationType, VariableNode,
                     build_schema, graphql_sync, parse)
from mcp.server.fastmcp import FastMCP

from .limits import MAX_BYTES
from .lineage import trace

mcp = FastMCP("etl-evidence", log_level=os.getenv("FASTMCP_LOG_LEVEL", "INFO"))
NAME = re.compile(r"[_A-Za-z][_0-9A-Za-z]*")
TYPE = "kind name ofType { kind name ofType { kind name ofType { kind name } } }"


def operations():
    path = os.getenv("ETL_OPERATIONS")
    return json.loads(Path(path).read_text(encoding="utf-8")) if path else {}


@mcp.tool()
async def trace_lineage(node: str, direction: Literal["up", "down"] = "up",
                        depth: int | None = None, kinds: list[str] | None = None) -> dict:
    """Trace a name or full node ID in the configured static scan. Up follows data sources,
    down follows impact. Optionally limit depth and edge kinds (e.g. reads, writes).
    Inspect status, evidence, unresolved references and limits before planning runtime checks.
    """
    return await asyncio.to_thread(trace, node, direction, depth, kinds)


@mcp.tool()
def catalog() -> dict:
    """List configured evidence queries, their purpose and required parameters."""
    specs = operations()
    queries = {key: {k: spec[k] for k in ("source", "description", "parameters", "branch_check")}
            for key, spec in specs.items() if key != "_graphql_roots"}
    return {"operations": queries, "scoped_graphql_roots": specs.get("_graphql_roots", {})}


async def graphql(document, variables, operation_name):
    url = os.getenv("ETL_GRAPHQL_URL")
    if not url:
        return {"gap": "ETL_GRAPHQL_URL is not configured"}
    token = os.getenv("ETL_GRAPHQL_TOKEN")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    async with httpx.AsyncClient(timeout=15) as client:
        async with client.stream("POST", url, headers=headers, json={
            "query": document, "variables": variables, "operationName": operation_name,
        }) as response:
            if response.status_code != 200:
                return {"gap": f"GraphQL HTTP {response.status_code}"}
            body = bytearray()
            async for chunk in response.aiter_bytes(8192):
                body.extend(chunk)
                if len(body) > MAX_BYTES:
                    return {"gap": "GraphQL result exceeds limit; narrow the scope"}
    result = json.loads(body)
    if result.get("errors"):
        return {"gap": "GraphQL returned errors; result may be incomplete",
                "errors": [str(e.get("message", ""))[:240] for e in result["errors"][:3]]}
    return {"data": result["data"]}


@mcp.tool()
async def schema(type_name: str = "") -> dict:
    """Discover the GraphQL query root, or inspect one named type and its arguments."""
    if not type_name:
        document, variables, name = "query Root { __schema { queryType { name } } }", {}, "Root"
    else:
        if not NAME.fullmatch(type_name):
            raise ValueError("Invalid GraphQL type name")
        fields = ("kind name fields { name args { name type { " + TYPE +
                  " } } type { " + TYPE + " } } inputFields { name type { " + TYPE +
                  " } } enumValues { name }")
        document = "query Inspect($t:String!){__type(name:$t){" + fields + "}}"
        variables, name = {"t": type_name}, "Inspect"
    path = os.getenv("ETL_GRAPHQL_SCHEMA")
    if path:
        local = build_schema(Path(path).read_text(encoding="utf-8"))
        result = graphql_sync(local, document, variable_values=variables)
        if result.errors or len(json.dumps(result.data).encode()) > MAX_BYTES:
            return {"gap": "Local schema lookup failed or exceeded the response limit"}
        return {"data": result.data, "source": "configured SDL"}
    return await graphql(document, variables, name)


@mcp.tool()
async def platform_query(document: str, variables: dict) -> dict:
    """Query the platform using the discovered schema. Get allowed root fields and required scope arguments from catalog."""
    if len(document) > 4096 or len(json.dumps(variables)) > 4096:
        raise ValueError("Query too large")
    definitions = parse(document, max_tokens=400).definitions
    if len(definitions) != 1 or not isinstance(definitions[0], OperationDefinitionNode):
        raise ValueError("Supply a single query without fragments")
    op = definitions[0]
    roots = op.selection_set.selections
    if op.operation != OperationType.QUERY or len(roots) != 1 or not isinstance(roots[0], FieldNode):
        raise ValueError("Supply a single query root")
    root = roots[0]
    allowed = operations().get("_graphql_roots", {})
    required = allowed.get(root.name.value)
    if not required:
        raise ValueError("Root is not configured for scoped queries")
    args = {a.name.value: a.value for a in root.arguments}
    for key in required:
        node = args.get(key)
        if not isinstance(node, VariableNode):
            raise ValueError("Scope arguments must be supplied as variables")
        scope = variables.get(node.name.value)
        if type(scope) not in (str, int) or not str(scope).strip() or len(str(scope)) > 256:
            raise ValueError("A nonempty scope identifier is required")

    def check(selection, depth):
        if (not isinstance(selection, FieldNode) or selection.name.value.startswith("__")
                or depth > 5 or selection.directives):
            raise ValueError("Unsupported selection")
        if selection.selection_set:
            for child in selection.selection_set.selections:
                check(child, depth + 1)

    check(root, 1)
    return await graphql(document, variables, op.name.value if op.name else None)



def mysql(statement, params):
    import pymysql

    if not os.getenv("ETL_MYSQL_HOST"):
        return {"gap": "ETL_MYSQL_HOST is not configured"}
    tls = os.getenv("ETL_MYSQL_CA")
    with pymysql.connect(host=os.environ["ETL_MYSQL_HOST"],
                         port=int(os.getenv("ETL_MYSQL_PORT", "3306")),
                         user=os.environ["ETL_MYSQL_USER"], password=os.environ["ETL_MYSQL_PASSWORD"],
                         database=os.environ["ETL_MYSQL_DATABASE"], connect_timeout=5, read_timeout=15,
                         ssl_ca=tls, ssl_verify_cert=bool(tls), ssl_verify_identity=bool(tls),
                         cursorclass=pymysql.cursors.SSDictCursor) as conn:
        with conn.cursor() as cursor:
            cursor.execute("SET SESSION MAX_EXECUTION_TIME=10000")
            cursor.execute("START TRANSACTION READ ONLY")
            cursor.execute(statement, params)
            rows = cursor.fetchmany(51)
            result = {"rows": rows[:50], "truncated": len(rows) > 50}
            encoded = json.dumps(result, default=str, ensure_ascii=False)
            if len(encoded.encode()) > MAX_BYTES:
                return {"gap": "MySQL result exceeds limit; use an aggregate query"}
            return json.loads(encoded)


def _verified_match(result, params):
    """Require one complete, scope-matched aggregate from a registered comparison."""
    if (params.keys() != {"node", "batch", "comparison"} or "gap" in result or result.get("truncated")
            or not all(isinstance(v, str) and v.strip() for v in params.values())):
        return False
    rows = result.get("rows")
    if isinstance(result.get("data"), dict):
        rows = list(result["data"].values())
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        return False
    row = rows[0]
    count = row.get("mismatch_count")
    return (all(row.get(k) == v for k, v in params.items())
            and row.get("complete") in (True, 1) and type(count) is int and count == 0)


@mcp.tool()
async def evidence(operation: str, parameters: dict) -> dict:
    """Run a named catalog operation using its exact parameters. Empty results are not failures."""
    spec = operations().get(operation)
    if not spec:
        return {"gap": "Unknown operation; inspect catalog"}
    if set(parameters) != set(spec["parameters"]) or any(
        not isinstance(v, (str, int, float, bool)) or len(str(v)) > 256 for v in parameters.values()
    ):
        raise ValueError("Supply the listed scalar parameters")
    statement = spec["statement"].strip()
    if spec["source"] == "graphql":
        # Only the named query can execute, even if a document has other operations.
        match = re.match(r"query\s+([_A-Za-z][_A-Za-z0-9]*)\b", statement)
        if not match:
            raise ValueError("Configured operation must begin with a named GraphQL query")
        result = await graphql(statement, parameters, match[1])
    elif spec["source"] == "mysql" and re.match(r"SELECT\s", statement, re.I):
        result = await asyncio.to_thread(mysql, statement, parameters)
    else:
        raise ValueError("Expected a configured SELECT or named GraphQL query")
    if spec.get("branch_check") is True and _verified_match(result, parameters):
        return {**result, "branch_match": parameters}
    return result


if __name__ == "__main__":
    mcp.run(transport="stdio")
