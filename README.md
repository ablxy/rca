# ETL 根因诊断助手

用于排查电商数仓的缺数和字段差异，也可以从报表、表、作业或实体追溯数据来源与下游影响。助手通过 Deep Agents 调用本地 MCP 服务，只读取证，输出带证据编号的中文报告。

[诊断方案](方案.md) · [数据源和血缘配置](rca/etl/README.md) · [查询配置示例](rca/etl/operations.example.json)

## 安装与自检

在仓库根目录使用 uv 和 Python 3.11 运行以下命令。自检无需模型密钥或生产数据库。

```bash
uv sync --locked
uv run --locked python -m rca.etl --help
uv run --locked python -m unittest discover -s tests -q
```

已有独立的 Python 3.11+ 虚拟环境时，也可执行 `python -m pip install -r requirements.txt`，后续命令去掉 `uv run --locked`。

## 发起第一次调查

在当前环境设置 `OPENAI_API_KEY` 和 `ETL_MODEL`，选择支持工具调用的模型。使用自定义兼容接口时再设置 `OPENAI_BASE_URL`。按调查目标接入以下来源。

| 调查目标 | 准备工作 |
| --- | --- |
| 查报表来源或变更影响 | 准备外部 lineage-tool 和扫描产物。将 `ETL_LINEAGE_GRAPH` 指向 lineage.json，如工具安装在另一环境，再设置 `ETL_LINEAGE_PYTHON` |
| 查源端快照和 RPA 采集 | 配置只读 GraphQL 接口和令牌，按实际 schema 登记查询 |
| 查 Kettle 执行和 MySQL 入库 | 配置只读 MySQL 账号，登记日志表和目标表查询 |

业务查询需将[示例文件](rca/etl/operations.example.json)复制到仓库外，按实际字段、权限和业务粒度修改，再将 `ETL_OPERATIONS` 设为副本的绝对路径。具体变量和 Kettle 日志定位方法见[接入说明](rca/etl/README.md)。

```bash
# 进入对话
uv run --locked python -m rca.etl
```

直接描述异常，Deep Agent 会开始调查并显示取证进度。缺少关键信息时，在下一行补充即可。例如：

```text
你 > 订单日报少了很多订单，帮我查一下。
Deep Agent > 请补充业务日期、批次。
你 > 12 月 14 日，B7 批次，按上海时间核对去重订单数。
```

用 `/new` 清空当前对话上下文，`/exit` 退出。也可继续使用单次命令。

```bash
# 前台追溯
uv run --locked python -m rca.etl run '从 orders 向上追溯四层，列出写入作业和来源表'

# 后台调查，保存并查询任务编号
case_id=$(uv run --locked python -m rca.etl submit '订单日报 B7 批次缺数，请按上海业务日核对去重订单数，区分原运行和补数')
uv run --locked python -m rca.etl status "$case_id"
```

## 先看血缘，再按依赖查数

```bash
uv run --locked python -m rca.etl run '追溯订单日报上游，先列出血缘各层，再按依赖并行核查 B7 原批次的订单数'
```

追溯成功后，前台先在标准错误流展示本次返回的节点和层号，标准输出保留最终 JSON。后台可用 `status` 查看 `lineage` 下各次追溯的层级。第 0 层是起点，后续层号表示沿指定方向的最少跳数。截断和深度限制会单独标明。

主 Agent 通过 `check_layers` 提交本次要核查的节点。最多 4 个子 Agent 同时取证。订单分支拿到自己的前置证据后就能继续查，退款分支仍可并行运行。如果两者汇合到同一张表，该表在本次计划内只查一次。每个子 Agent 只收到直接前置任务的摘要。

- 在 `progress.running` 查看正在运行的节点及其 BFS 层号，`waiting` 表示尚未开始的节点，`results` 记录各节点的证据、缺口或跳过原因。按 `trace_id`、`layer`、`node` 可在 `evidence` 中复核查询。
- 只有接入[全量比对操作](rca/etl/README.md#全量比对与分支剪枝)且满足证据条件，才会跳过已排除分支的后续查数。默认示例未启用剪枝。

## 复核结果

`status` 返回当前任务快照，可用同一编号再次查询。默认记录位于项目下的 `logs/etl/<任务编号>/case.json`，调用日志在同目录的 `agent.jsonl`。可通过 `ETL_CASES` 更改根目录。记录包含查询参数与返回值，请限制访问并在分享前脱敏。

- 用 `report` 中的 E 编号查阅 `evidence`，核对批次、时间和文件版本。只有静态血缘时，只能说明依赖关系。
- `finished` 表示调查已结束，根因仍可能缺少证据。`timed_out` 表示已用完 300 秒预算，已保存的证据仍可查看。`error` 表示调查过程出错。
- 后台任务在本机运行，主机重启后不会自动恢复。助手不会触发重跑、补数或修改数据。

## 许可

[MIT](LICENSE)
