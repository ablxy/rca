# ETL lineage 追溯接入 rca agent（含 lineage 元模型差异修正）

> 状态：草稿待发布（GitHub Issues，标签 `ready-for-agent`）。发布通道受阻：本机未安装 gh CLI（winget 亦不可用，无 GH_TOKEN）。安装后可直接发布本文件内容。

## Problem Statement

报表/表出数异常时，值班工程师要先用 lineage-tool 命令行手工追溯「报表 ← 数据集 ← 表 ← 转换 ← 作业 ← 实体」的嫌疑链路，再把结论人工转录给 rca agent 取证（GraphQL/RPA/MySQL/Kettle 日志）。两步割裂，链路结论靠人肉搬运，调查入口不统一。

同时，lineage 元模型存在四处与文档/直觉不符、且未显式说明的差异（悬空的 query_dataset、language 位于 reportset 下游、废弃目录仍被扫描、job 经 SQL 条目直连读写表），追溯结果容易被误读，agent 也无法据此区分真实链路与配置残留。

## Solution

rca agent 增加只读「链路追溯」能力：在调查请求中给出任一报表/表/作业/实体节点，agent 自动获得上下游链路（语义与 lineage-tool 的 trace 完全一致），先追溯圈定嫌疑链路，再沿链路规划取证，一次调查内闭环。

同时修正 lineage 元模型的已知差异：query_dataset 悬空引用清理、废弃目录扫描策略、文档方向描述与实测对齐，使图谱语义、文档与 agent 行为三者一致。

## User Stories

1. As an ETL 值班工程师, I want to 在调查请求里直接给出报表名、由 agent 自动反查它的完整上游链路, so that 我不必先手工跑命令行追溯再粘贴结果。
2. As an ETL 值班工程师, I want to 给出一个表名或作业名就能正向追踪下游、看到数据最终流向哪些报表和表, so that 我能评估一次故障或变更的影响面。
3. As an ETL 值班工程师, I want to agent 在追溯后沿链路规划取证顺序（先源头后加工，或反之）, so that 证据收集覆盖链路每个环节且不遗漏。
4. As an ETL 值班工程师, I want to 链路结果标注每条边的类型（runs/writes/reads/executes_job/exports/lang/triggers/…）和证据文件, so that 我能核对 agent 推理的依据。
5. As an ETL 值班工程师, I want to 追溯结果区分「确认的边」与「悬空/歧义引用」, so that 我不会把配置残留当成真实链路。
6. As an ETL 值班工程师, I want to query_dataset 这类当前无解析实例的边类型不虚构出现, so that 报告中不出现伪链路。
7. As an ETL 值班工程师, I want to 从报表向上追溯时不穿过 language 多语言文件（它们在 reportset 下游）, so that 链路解释符合实际引用关系。
8. As an ETL 值班工程师, I want to 实体触发链（entity triggers→job runs→trans writes→table）在追溯中完整呈现, so that 我能定位实体驱动的数据异常源头。
9. As an ETL 值班工程师, I want to 追溯包含 job 经 SQL 条目直接读写表的旁路（不经 trans）, so that SQL 型作业的表依赖不被漏掉。
10. As an ETL 值班工程师, I want to 追溯覆盖 share/includes 分支与 data_model 分层加工链（model）, so that 共享 SQL 片段和数仓分层依赖都进入链路。
11. As an 报表业务方（分析师）, I want to 只描述「某报表指标不对」、agent 能从报表自动定位到数据源头并给出根因候选, so that 我不需要了解底层表和作业名。
12. As an 数仓开发, I want to lineage 文档（索引/域文档）中的方向描述、示例与实测边数一致, so that 按文档理解图谱不会踩坑。
13. As an 数仓开发, I want to 废弃目录中的 dataset 被跳过或明确标记, so that 追溯结果不含已下线资产。
14. As an 平台管理员, I want to 链路追溯是只读操作且响应限幅, so that 诊断不污染元数据、也不拖垮服务。
15. As an agent 维护者, I want to 追溯工具返回紧凑链路子图而非全图, so that 不超出 agent 的上下文与响应预算。
16. As an agent 维护者, I want to 追溯深度与边类型可配置, so that 大图场景下调查预算可控。
17. As an agent 维护者, I want to 「无此节点/名称歧义」返回可区分的显式状态, so that agent 能引导补充完整节点 ID 而非误判为无链路。

## Implementation Decisions

- 图谱来源：lineage-tool 的扫描产物（图谱 JSON）作为只读输入接入 rca agent 的证据服务（MCP）。图谱更新仍由 lineage-tool 扫描流程负责，agent 不修改图谱。
- 新增只读「链路追溯」工具：入参为节点名或完整 ID、方向（up/down）、可选深度与边类型过滤；出参为紧凑链路结构（节点、边、边类型、证据、置信度）。语义与 lineage-tool 的 trace 完全一致：边为数据流/影响流方向，up 走入边（数据来源），down 走出边（消费方）。
- 方向约定不另造第二套：反向 kind 集合（includes/exports/calls/plugin_ref/lang/reads/global_param 表示「解析目标→引用节点」）沿用 lineage-tool 现有约定。
- 四条已验证链路作为行为基线：
  - Kettle 调度链：job runs→trans；trans writes→table；table reads→trans；trans executes_job→job。
  - 数仓分层链：table reads→model；model writes→table；分层目录到库的映射（ods/dim/dm/dw/dws）沿用现有映射。
  - 报表消费链：table reads→dataset；share includes→dataset；dataset exports→reportset；reportset lang→language。
  - 实体触发链：entity triggers→job；entity entity_table/sync_doris/query_dataset→table/dataset。
- 四个已验证差异点作为行为约束：
  1. query_dataset 当前零条解析边（仅一条悬空引用）：追溯结果不得虚构该边，悬空引用以显式状态返回。
  2. language 位于 reportset 下游：从报表向上追溯不经过 language；从 language 节点起向上先到 reportset。
  3. 无 includes 边的 dataset（如废弃目录中的示例数据集）属正常：includes 是通用模式而非必经环节。
  4. job 可经 SQL 条目直接读写表（不经 trans）：链路解释需包含该旁路。
- Agent 调查提示词扩展：先追溯圈定嫌疑链路，再沿链路规划取证；按边类型解释节点关系；证据编号规则不变。
- 元模型修正（合并进本 spec，代码位于 lineage-tool 所在仓库）：
  1. query_dataset 悬空引用：清理残留配置或补齐目标解析，二选一，并在悬空报告中归类说明。
  2. 废弃目录（「废弃」）扫描策略：跳过或打「已废弃」标记，且可被追溯工具过滤。
  3. 文档纠正：索引/域文档中 language 方向、示例描述与实测边数对齐。
  4. 悬空/歧义报告沿用现有分类框架，仅在必要时新增类目。
- 跨仓库拆分：agent 侧改动在 rca 仓库；元模型修正（悬空清理、目录策略、文档）在 lineage-tool 所在仓库。同一 issue 跟踪，实现时按仓库分别提交。
- 安全约束不变：新工具只读、响应限幅、图谱输入为静态扫描产物，不引入运行时血缘查询。

## Testing Decisions

- 唯一测试缝隙（用户已确认）：agent 调查入口的端到端行为。给定节点输入 + fixture 证据源 + fixture 图谱，断言最终调查报告中链路结论的正确性；不断言内部调用序列或工具调用次数。
- 好的测试只测外部行为：报告包含/区分了哪些链路节点、边类型与方向；悬空引用的呈现方式；目录过滤后的图谱内容。不测内部数据结构。
- fixture 图谱：从真实扫描产物裁剪，覆盖四条链路基线 + 四个差异点场景（language 下游、query_dataset 悬空、无 includes 的 dataset、job 直连表旁路）。
- 模型确定性：端到端断言依赖模型行为，测试用确定性模型替身驱动工具调用循环（复用 agent 入口对模型与工具的注入点），避免 flaky。
- 元模型修正的测试沿用 lineage-tool 现有测试套件先例（CLI、解析器、引用解析、图遍历、报告），新增用例针对悬空归类与目录过滤策略。

## Out of Scope

- lineage-tool 扫描器重写、新增节点/边类型（如字段级血缘、运行时血缘）。
- ebi-etl 运行时（Kettle 执行、调度、pipeline DAG）的任何改动。
- 悬空引用全量清理（仅处理 query_dataset 类已知项，其余保持现有报告归类）。
- 实时/运行时血缘与可视化前端。
- rca agent 现有取证工具（GraphQL/MySQL/Kettle 日志）的行为变更。

## Further Notes

- 验证基线（本次实测）：图谱约 10.8k 节点 / 28k 边；关键边实测条数：runs 787、executes_job 487、trans writes→table 647、table reads→trans 541、table reads→model 3255、model writes→table 644、table reads→dataset 9668、includes（share→dataset）2457+95、exports 782、lang 280、triggers 26、entity_table 193、sync_doris 85、query_dataset 0。
- 悬空引用约 69、歧义约 14，已有分类报告；「外部部署作业（triggers/runs 目标不在仓库）」是悬空的常见类别，追溯时按「部署在服务器或其他仓库」解读。
- 追溯工具返回需为链路子图而非全图，避免超出 agent 上下文与响应限制。