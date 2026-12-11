# 电商 ETL 根因诊断

面向源平台 → RPA → Kettle → MySQL 链路。安装到已有 Python 3.11+ 解释器，在仓库根目录运行。ETL 入口使用 Deep Agents 内存后端，通过 stdio 调用随项目提供的 MCP 服务。旧版 benchmark 的依赖独立，两个入口对模型 SDK 的版本要求不同。

```bash
python -m pip install -r rca/etl/requirements.txt
export ETL_MODEL='你的支持工具调用的 OpenAI 兼容模型名'
# 在运行环境中设置 OPENAI_API_KEY；自定义模型服务另设 OPENAI_BASE_URL。
cp rca/etl/operations.example.json /tmp/etl-operations.json
export ETL_OPERATIONS=/tmp/etl-operations.json
```

## 从报表追溯数据来源

将 `ETL_LINEAGE_GRAPH` 设为 lineage-tool 扫描生成的 `doc/lineage/lineage.json` 的绝对路径。
保留同次扫描的 `dangling-report.md` 在图谱旁，供调查识别悬空和歧义引用。图谱更新由 lineage-tool 的扫描流程负责。
追溯读取图中的 `nodes` 和 `edges`，按边上的 `source`、`target` 和 `kind` 遍历。
旧扫描中的数据集路径若含名为「废弃」的目录，默认从查询结果排除。
当扫描缺少引用分类，或旁边的报告无法识别时，调查会注明证据缺口；已解析的边仍可查询。

```bash
export ETL_LINEAGE_GRAPH=/srv/ebi/doc/lineage/lineage.json
python -m rca.etl run '订单日报在 B7 批次的金额偏低，请从报表追溯来源并查找原因'
python -m rca.etl run '从实体 entity:示例/订单 向下追两层，哪些表和作业会受影响？'
```

`trace_lineage` 的 `up` 沿入边查来源，`down` 沿出边查影响。可在请求中指定追溯深度和边类型。
短名匹配多个节点时，选用返回的完整 ID 继续调查。链路中的边保留扫描方向，例如
`table → dataset → reportset → language`，作业中的 SQL 也可直接读写表。
报告用 E 编号引用静态依赖和各次运行观测。图谱截断时可缩小深度或边类型，实际批次的故障原因需结合运行观测核实。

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

submit 启动本机后台进程。status 返回阶段、每次取证的时间、参数、结果和报告。记录默认保存在 ~/.etl-rca，可用 ETL_CASES 改目录。诊断预算为 300 秒；超时会保留已落盘的证据。后台模式适合同一台持续运行的主机，主机重启后不会自动恢复 worker。报告中的 E 编号对应本次调查的证据。技术失败、证据缺失和作业失败需要分别解读。
