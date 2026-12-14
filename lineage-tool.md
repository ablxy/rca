# lineage-tool 说明

> 综合来源：工具自带 README、设计文档（doc/specs/2026-12-09）、源码核查与 2026-12 全量图谱实测（10785 节点 / 28045 边）。

## 1. 定位

静态扫描 EBI dataset 仓库（dataset / dataset_share / entity_config / kettle / reportset / reportset_language / groovy / data_model / ddl），构建**节点级**数据链路图，回答三个问题：

- 这个报表/数据集的数据**从哪来**？（上游：表 → ETL → 模型 → 数据集）
- 这张表/实体改动后**影响谁**？（下游：数据集 → 导出 → 多语言）
- 中间**经过哪些加工节点**？（share 片段、kettle job/trans、data_model 脚本）

选型为静态扫描（方案 A）：离线、可重复、零运行时侵入；代价是 VTL 动态分支、前端计算数据集、仓库外作业无法覆盖——以悬空/歧义报告显式管理，**不假装完整**。零第三方依赖，Python ≥ 3.9 纯标准库；全量扫描约 25 秒。

## 2. 快速使用

```powershell
# 免安装（仓库根目录下）
$env:PYTHONPATH = "<仓库根>/tools/lineage-tool/src"
python -m lineage_tool scan                                   # 重建索引 → doc/lineage/
python -m lineage_tool trace <节点名或完整id> --up            # 上游（默认）
python -m lineage_tool trace <节点名> --down --format mermaid # 下游 mermaid 图

# 或安装 console script
pip install -e <仓库根>/tools/lineage-tool
lineage-tool scan / lineage-tool trace ...
```

`trace` 常用参数：`--up/--down/--both`、`--depth N`、`--kind <关系>`（可多次）、`--format text|mermaid|json`、`--graph <lineage.json 路径>`。名称歧义时列出候选，用完整节点 id 消歧（如 `entity:营销/促销管理/t_apd_promo_plan`）。

## 3. 工作原理

```
scan (编排)
 ├─ parsers.*    每类文件 → (节点, 未解析引用 Ref)
 │    └─ sqlparse  VTL 剥离 / @Link / 表引用 / CTE 识别
 ├─ resolve      Ref → 有向边（名称/路径提示/表注册表），记录悬空/歧义
 └─ report       lineage.json / README / dangling-report / domains/*.md
trace (CLI)      加载 lineage.json → BFS 子图 → text/mermaid/json
```

- **两阶段扫描**：先建全部节点与表注册表（ddl + data_model 目标表），再统一解析引用成边——保证前向引用可解析。
- **方向约定**：边 = 数据流/影响流方向（source 产出数据或发起动作 → target）。`REVERSE_KINDS`（includes/exports/calls/plugin_ref/lang/reads/global_param）在解析时翻转：Ref 由引用方发出，翻转后边 = 解析目标 → 引用方（如 `table --reads--> dataset`、`share --includes--> dataset`）。
- **遍历语义**：`--up` 沿入边回溯（数据来源），`--down` 沿出边前进（数据去向）。
- **容错**：空/纯空白 JSON 视为 `{}`；字符串内控制字符 `strict=False` 恢复；真正非法 JSON/XML 记录错误并建 `parse_error` 节点，不中断扫描。

## 4. 元模型

### 4.1 节点（10 种）

id 规则：`{type}:{相对类型根目录路径去扩展名}`；表节点 `table:{db}.{表名小写}`，无 db 上下文时 `table:{裸名}`。被引用但无 DDL 的表建 `no_ddl` 桩节点（区别于悬空引用，保持链路连通）。

| 类型 | 数量 | 来源 |
|---|---|---|
| dataset | 3755 | dataset/ 数据集 SQL（VTL），跳过 temp-/_/result 临时文件 |
| table | 3737 | ddl/ 物理表 + data_model/ 目标表 + 引用桩节点 |
| job | 1144 | kettle/*.kjb |
| trans | 518 | kettle/*.ktr |
| model | 487 | data_model/ 模型加工脚本（按层映射 db：ods/dim/dm/dw/dws → ebi_*） |
| reportset | 432 | reportset/ 导出配置 |
| language | 282 | reportset_language/ 多语言 properties |
| entity | 248 | entity_config/ 实体配置 |
| share | 169 | dataset_share/ @Link 共享 SQL 片段（CTE 片段） |
| groovy | 13 | groovy/ 服务端脚本 |

### 4.2 边类型一览（方向 = 实现实测，括号为 2026-12 边数）

| 关系 | 方向 | 提取依据 | 实测 |
|---|---|---|---|
| reads | 表 → 读取方 | SQL FROM/JOIN；ktr TableInput/ExecSQL；kjb SQL/EVAL_TABLE_CONTENT | 19070（→dataset 9668 / →job 5016 / →model 3255 / →share 590 / →trans 541） |
| writes | 写入方 → 表 | DML；ktr TableOutput/InsertUpdate；model 目标表 | 2955（job 1663 / trans 647 / model 644 / dataset 1） |
| includes | share → dataset/share | SQL `@Link(name)` | 2552（→dataset 2457 / →share 95） |
| exports | dataset → reportset | rowScope[].name、dataSetId | 782 |
| executes_job | trans → job | ktr JobExecutor 步骤 | 487 |
| runs | job → trans | kjb TRANS 条目 | 787 |
| runs_job | job → job | kjb JOB 条目 | 3 |
| lang | reportset → language | 文件名 `{reportset}_{zh|en}.properties`；共享包经 lang.sourceProperties | 280 |
| entity_table | entity → 表 | 实体自身 MySQL 表（meta-physical-storage） | 193 |
| sync_doris | entity → 表 | meta-sync-doris{db,table}（StarRocks） | 85 |
| query_table | entity → 表 | meta-query-table | 64 |
| constraint_dataset | entity → dataset | meta-constraint-insert/transfer.dataset | 91 |
| options_dataset | entity → dataset | meta-dataset.dataset-name | 1 |
| query_dataset | entity → dataset | meta-query-dataset | **0**（仅 1 条悬空引用） |
| triggers | entity → job | meta-etl-invoke-conf.jobName | 26 |
| affect_log | entity → 表 | meta-affect-log-conf.table | 28 |
| entity_ref | entity → entity | two-step-transfer.ref / constraint-ref / $ref | 110 |
| plugin_ref | dataset → dataset | _cfg.json 插件 subPdDataSetName/dataSetName/queryDatasetName | 486 |
| calls | dataset → groovy | getDataset('字面量')；其它字面量为 inferred | 22 |
| global_param | dataset → reportset | includeGlobalParam "{dataset}.header" | 23 |

### 4.3 四条典型链路（已实测验证）

1. **Kettle 调度链**：job `runs`→ trans `writes`→ table；table `reads`→ trans `executes_job`→ job（JobExecutor 嵌套）。
2. **数仓分层链**：table（如 ebi_ods.源表）`reads`→ model `writes`→ table（如 ebi_dws.目标表）。
3. **报表消费链**：table `reads`→ dataset `includes←` share（@Link）；dataset `exports`→ reportset `lang`→ language。
4. **实体触发链**：entity `triggers`→ job → trans → table；entity `entity_table`/`sync_doris`/`query_dataset`→ table/dataset。

## 5. 输出产物（doc/lineage/，共 131 个文件）

| 文件 | 内容 |
|---|---|
| lineage.json | 完整图（节点+边），trace 的数据源，单行 JSON |
| README.md | 总览：节点/关系统计、业务域目录、使用方法 |
| dangling-report.md | 悬空（69）/歧义（14）/解析错误（2），含分类解读 |
| domains/<业务域>.md | 按一级目录分域：成员清单 + 直接上下游 + 关键链路 mermaid 图 |

悬空分类解读：前端/运行时计算数据集（预期）、缺失共享片段（遗留）、孤儿语言包（reportset 已删）、外部部署作业（triggers/runs 目标不在仓库）、配置残留（建议清理）。

## 6. 已知不一致与差异点（本次核查发现，待处置）

1. **README「边」表 4 个 kind 方向与实现相反**：query_dataset / constraint_dataset / options_dataset 的 README 写 `dataset → entity`，query_table 写 `表 → entity`；但实现与生成的图中均为 `entity → dataset/表`（这 4 个 kind 未列入 REVERSE_KINDS）。按 README/设计文档自述的「数据流：生产者 → 消费者」约定，这 4 类应翻转——疑似实现遗漏，导致 trace 对这 4 类边上下游取反。
2. **query_dataset 当前 0 条解析边**：仅 1 条悬空引用（t_apd_promo_plan_edit → promoPlanProcessApdList）。
3. **language 在 reportset 下游**：从报表 `--up` 不经过 language；仅从 language 起点 `--up`（或 reportset `--down`）才可达。
4. **job 可经 SQL 条目直接读写表**（不经 trans）：reads→job 5016、job writes 1663，链路解释需含此旁路。
5. **废弃目录仍被扫描收录**（如 dataset/市场分析/废弃/ 下的数据集照常进图）。
6. 测试数量口径不一致：工具 README 写 93 个用例、设计文档写 94。

## 7. 局限

列级血缘不做（仅节点级）；VTL `#if` 动态分支/运行时变量只做静态提取；前端计算数据集（`*_total`/`*_summary`）为预期悬空；部署在服务器/其它仓库的 kettle 作业表现为悬空 triggers/runs；groovy 非 getDataset 字面量引用为 inferred（可选，有噪声）。

## 8. 与 rca agent 的关系

lineage-tool 负责静态链路定位（谁在链上），rca agent（E:\code\rca\rca\etl）负责运行时取证（GraphQL/RPA/MySQL/Kettle 日志），二者互补、尚未集成——集成 spec 见 `.scratch/spec-etl-lineage-rca.md`。环境备注：本机 python 不在 PATH 时用 `tools/lineage-tool/.venv/Scripts/python.exe`；lineage.json 为单行 JSON，检索用 `rg -o` 上下文提取或 JSON 解析。