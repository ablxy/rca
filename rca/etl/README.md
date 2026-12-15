# 电商 ETL 根因诊断

面向源平台 → RPA → Kettle → MySQL 链路。安装到已有 Python 3.11+ 解释器，在仓库根目录运行。ETL 入口使用 Deep Agents 内存后端，通过 stdio 调用随项目提供的 MCP 服务。

```bash
python -m pip install -r rca/etl/requirements.txt
export ETL_MODEL='你的支持工具调用的 OpenAI 兼容模型名'
# 在运行环境中设置 OPENAI_API_KEY；自定义模型服务另设 OPENAI_BASE_URL。
cp rca/etl/operations.example.json /tmp/etl-operations.json
export ETL_OPERATIONS=/tmp/etl-operations.json
```

## 对话调查

运行 `python -m rca.etl` 或 `python -m rca.etl chat`，输入问题后按回车启动 Deep Agent。终端显示本轮调查编号、工具返回、血缘和核查进度。收到追问后可直接补充批次或完整节点 ID，也可在报告后继续追问。

每轮单独保存 `case.json`，通过 `previous_case` 关联上一轮。等待补充时状态为 `waiting_for_input`。模型会看到当前对话的历史问题和回复，每轮重新取证，E 编号仅在本轮有效。输入 `/new` 开始新对话，`/exit` 退出。退出后不自动恢复上下文，已有记录仍可通过 `status` 查看。

`chat`、`run` 和后台调查默认将调用日志写入项目下的 `logs/etl/<调查编号>/agent.jsonl`。对话开始时终端会显示日志路径，调查期间可用 `tail -f` 跟踪它。日志记录模型与工具的调用、耗时、错误类型以及落盘的证据编号。日志不含密钥、原始提示词、工具入参或业务结果。取证入参、结果和报告仍在同目录的 `case.json`。

## 从报表追溯数据来源

MCP 调用 `python -m lineage_tool trace --format json`，由 lineage-tool 统一解析名称、选择边和遍历图谱。
将 `ETL_LINEAGE_GRAPH` 设为扫描产物 `doc/lineage/lineage.json` 的绝对路径，并在旁边保留同次扫描的
`dangling-report.md`。扫描和图谱更新由 lineage-tool 负责。

如果已用 uv 在另一个仓库运行 lineage-tool，设置 `ETL_LINEAGE_PYTHON` 指向该项目虚拟环境的解释器。
例如在 PowerShell 中，按实际仓库位置调整路径，先验证工具能输出 JSON。

```powershell
$env:ETL_LINEAGE_PYTHON = 'E:\code\dataset\tools\lineage-tool\.venv\Scripts\python.exe'
$env:ETL_LINEAGE_GRAPH = 'E:\code\dataset\doc\lineage\lineage.json'
& $env:ETL_LINEAGE_PYTHON -m lineage_tool trace orders --up --depth 4 --format json --graph $env:ETL_LINEAGE_GRAPH
python -m rca.etl run '向上追溯 orders 四层，列出写入作业及来源表'
```

省略 `ETL_LINEAGE_PYTHON` 时使用 RCA 的 Python 解释器。可在该环境安装数据集仓库中的工具。

```bash
python -m pip install -e /srv/ebi/tools/lineage-tool
export ETL_LINEAGE_GRAPH=/srv/ebi/doc/lineage/lineage.json
python -m rca.etl run '订单日报在 B7 批次的金额偏低，请从报表追溯来源并查找原因'
python -m rca.etl run '从实体 entity:示例/订单 向下追两层，哪些表和作业会受影响？'
```

`trace_lineage` 的 `up` 沿入边查来源，`down` 沿出边查影响。深度和边类型分别传给 `--depth` 和可重复的 `--kind`。
短名匹配多个节点时，选用返回的完整 ID 继续调查。MCP 读取 JSON 子图中的 `nodes` 和 `edges`，
保留各条边的 `source`、`target`、`kind`、证据和置信度。旧图中位于「废弃」目录的数据集及其直接关联边会被过滤。
悬空和歧义引用优先从返回结果读取，缺项从同次扫描的引用报告补充，无法识别的分类会标明缺口。

成功追溯的节点带有 `bfs_depth`，起点为 0。前台按层预览，后台可读取 `lineage.E1.layers`（将 E1 换成实际追溯编号）。有成功追溯后，主 Agent 通过 `check_layers` 派发查询，直接的 `evidence`、`platform_query` 调用会被要求改走调度。没有成功追溯时仍支持独立取证。

`progress` 记录最近一次计划，`previous_plans` 保留此前各次计划。不同层的节点可以同时出现在 `running` 中。原先的单一层号和节点列表已由 `running` 的节点到层号映射取代，`completed` 现在存节点 ID。`checking` 表示取证中，`collected` 表示各任务已有结果，`interrupted` 表示中途终止。任务是否结束以顶层 `state` 为准。结果中的 `blocked_by` 列出缺少观测的必需前置节点，`skipped_by` 列出跳过该节点的依据。

单次命令超时为 20 秒，MCP 血缘结果上限为 32 KiB。遇到截断时可缩小深度或限定关系类型。
若解释器、图谱或返回格式有误，调查会标记血缘工具不可用。报告用 E 编号引用静态依赖和运行观测。
同一作业读写多张表时，需通过具体写入 SQL 或转换配置核实输入关系，再结合故障批次的运行记录判断根因。

## 全量比对与分支剪枝

默认会执行计划中的所有可运行节点。要允许跳过证据已充分的上游分支，可在 `ETL_OPERATIONS` 中为可信的固定查询设置 `"branch_check": true`。查询必须按原始批次和明确的业务口径完成全量比对，涵盖缺失、多余及该口径规定的字段差异。普通行数汇总、样本和作业状态不得登记为全量比对。

以下为可添加到操作目录的示例条目，需将视图替换为有真实比对记录的只读视图。每个范围只应有一条结果。

```json
{
  "compare_branch": {
    "source": "mysql",
    "description": "按 node、batch 和 comparison 核查全量交易键差异，口径为 order_keys_v1",
    "parameters": ["node", "batch", "comparison"],
    "branch_check": true,
    "statement": "SELECT node, batch, comparison, complete, mismatch_count FROM diagnostic_comparisons WHERE node=%(node)s AND batch=%(batch)s AND comparison=%(comparison)s LIMIT 2"
  }
}
```

查询必须原样返回完整节点 ID、批次和比对口径三个字符串，且 `complete` 为真或 1，`mismatch_count` 为整数 0。MySQL 返回单行，GraphQL 固定查询返回单根对象。服务核对参数后附加 `branch_match`。主 Agent 还要在计划中明确填写相同的 `batch` 和 `comparison`，子 Agent 只执行这一条业务观测并引用它。满足这些条件后，调度器才会考虑剪枝。

下游影响分析、有循环或未解析引用、血缘不完整或被截断时不剪枝。共享来源的任一路径仍需核查时，继续查询该来源。最终报告列出跳过节点及 E 编号，不能把跳过的节点视为已经查证。

## 接电商平台、RPA 和目标库

设置 ETL_GRAPHQL_URL 和只读 ETL_GRAPHQL_TOKEN。schema 工具默认通过 introspection 查看 query 根类型或指定类型。如果平台禁用 introspection，将导出的 SDL 文件绝对路径放入 ETL_GRAPHQL_SCHEMA。schema 用于发现字段，业务取数仍需在线接口。

把 operations 文件里的示例字段替换为实际 schema。在 `_graphql_roots` 中列出允许查询的根字段，以及必须提供的精确范围参数（例如不可为空的批次 ID）。平台查询工具支持按 schema 选择返回字段。只配置后端会强制授权、按等值范围过滤的诊断接口。后端应限制查询开销和分页大小。没有合适根字段时，可用有名称的固定查询从平台取得批次、分页、文件版本和发布记录。RPA 若不由 GraphQL 暴露，可将对应操作配置为读取调度器导入的日志视图。

设置 ETL_MYSQL_HOST、ETL_MYSQL_DATABASE、ETL_MYSQL_USER、ETL_MYSQL_PASSWORD。端口由 ETL_MYSQL_PORT 指定，默认 3306。ETL_MYSQL_CA 指定 CA 文件并验证服务端身份。使用只对诊断表或脱敏视图有 SELECT 权限的账号。SQL 由部署者登记，模型仅传绑定参数。根据真实表粒度配置 warehouse_batch，必要时另加按批次汇总差异字段、缺失业务键、合法过滤和 upsert 的查询。样本最多 50 行，超限会标记或返回缺口。

## 找到 Kettle 的历史状态

拿到实际调度使用的 .kjb 或 .ktr 后运行：

```bash
python -m rca.etl inspect-kettle ./orders.kjb
python -m rca.etl inspect-kettle ./load_orders.ktr
```

输出是日志连接名、库名、表名和已启用的列。用它替换 kettle_job、kettle_transformation、kettle_steps 中的示例表名和列名。若使用变量，按调度实例的环境解析。先用作业名和日志库时区的时间窗口找到候选运行，再用转换运行 ID 查步骤计数。业务批次与 PDI 运行号需由调度记录、文件版本或加载审计关联。不同数据库可由 DBA 提供只读统一视图。

表名为空时，检查 Spoon 作业或转换的日志设置及调度器覆盖的变量。仅运行 Kitchen/Pan 并把日志写入文件的部署，可由调度平台通过 GraphQL 提供历史执行记录，或将其导入只读视图；当前适配器不直接读取远程日志文件。未保存原始记录时，报告只能给出可核实的范围。

## 发起和复核调查

```bash
python -m rca.etl run '订单表在批次 B7 缺数，请核对 Asia/Shanghai 业务日和原始采集版本'
python -m rca.etl submit '查 B7 的实付金额差异，区分原始运行和补数'
python -m rca.etl status <submit返回的UUID>
```

submit 启动本机后台进程。status 返回阶段、每次取证的时间、参数、结果和报告。记录默认保存在项目下的 `logs/etl`，可用 `ETL_CASES` 改目录。未设置 `ETL_CASES` 时，`status` 也能读取原先保存在 `~/.etl-rca` 的记录。诊断预算为 300 秒；超时会保留已落盘的证据。后台模式适合同一台持续运行的主机，主机重启后不会自动恢复 worker。报告中的 E 编号对应本次调查的证据。技术失败、证据缺失和作业失败需要分别解读。
