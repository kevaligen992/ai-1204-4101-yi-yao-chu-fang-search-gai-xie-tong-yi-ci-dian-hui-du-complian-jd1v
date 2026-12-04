# SPEC — rx_synonym_router 领域契约与接口规范

## 1. 业务目标与边界

`rx_synonym_router` 面向医药电商搜索前处理链路，解决三个核心工程问题：

1. **受版本约束的查询理解与改写**：把患者口语化、中英混排、含全角或特殊符号的购药输入归一化为保留原串偏移的词元，抽取剂量与剂型约束，按当前生效的通用名同义词典展开为可执行的布尔/加权查询树（AST）。
2. **灰度生效与事务回滚**：以 SQLite WAL 持久化词典版本，在二维区间（半开生效时间窗 × 半开流量桶）上强制排重，支持确定性分桶灰度发布与一键回滚，并同步更新下游缓存与合规规则。
3. **合规禁售拦截与可审计账本**：对麻醉药、一/二类精神药与处方药实施严格优先级仲裁；对分布外（OOD）未知字符串进行置信度拒识；每次改写或阻断均写入带 SHA-256 链式摘要的审计回执表。

## 2. 数据契约（SQLite WAL 表结构）

核心表均由 `src/rx_synonym_router/core/lexicon_db.py` 初始化并启用 `PRAGMA journal_mode=WAL` 与外键约束：

| 表名 | 主键 | 关键字段 | 业务语义 |
| --- | --- | --- | --- |
| `lexicon_versions` | `version_id` | `channel`, `status`, `effective_from`, `effective_to`, `bucket_start`, `bucket_end`, `fingerprint` | 词典版本主记录与二维生效窗口；回滚后 `status=ROLLED_BACK` 立即对新请求失效 |
| `lexicon_synonym_pairs` | `id` | `version_id`, `left_term`, `right_term`, `atc_code`, `otc_class` | 商品名/通用名/英文名无向同义边 |
| `lexicon_compliance_rules` | `id` | `version_id`, `rule_id`, `term`, `action`, `risk_category`, `priority`, `notice_code` | 版本绑定的合规禁售与处方校验规则 |
| `lexicon_rollback_events` | `event_id` | `channel`, `from_version_id`, `to_version_id`, `reason`, `operator`, `rolled_back_at` | 渠道词典回滚操作留痕 |
| `rewrite_audit_receipts` | `receipt_id` | `request_id`(UNIQUE), `idempotency_key`, `outcome_json`, `lexicon_version_id`, `lexicon_fingerprint`, `compliance_action`, `query_dsl`, `lineage_json`, `prev_chain_hash`, `chain_hash` | 每个请求号唯一的链式防篡改改写回执；幂等键绑定（query, channel），结果快照供免重算重放 |

### 2.1 请求号幂等与回滚失效不变量

1. **一请求号一回执**：`rewrite_audit_receipts.request_id` 上有 UNIQUE 索引。同一 `request_id` 的重试或并发到达不新增回执；存在性检查与 INSERT 在同一写事务（数据库锁串行化）内完成，先到者落单，后到者回读首张回执及其 `outcome_json` 快照返回首次结论。
2. **异参同号拒绝**：`idempotency_key = sha256(raw_query, channel)`。同号但 query 或 channel 不同时抛 `IDEMPOTENCY_REQUEST_CONFLICT`（HTTP 409），首张回执原样保留、绝不覆盖。幂等闸门在词典解析之前执行。
3. **回滚即失效且不产生第二结论**：回滚把版本置为 `ROLLED_BACK`，新请求经 `resolve_active` 只会命中 `ACTIVE` 版本，无法再落到已撤版本；旧 `request_id` 重放命中幂等闸门，直接返回原回执而不会按新版本重算，因此同一请求永远只有一份结论。按请求号回查时根据版本当前状态标注 `lexicon_status` 与 `decision_valid`（仅 `ACTIVE` 为真）。
4. **回查唯一、链可连续核**：`GET /api/receipt?request_id=...` 只返回该请求号对应的这一张回执，并附 `chain_verified`；全表 SHA-256 哈希链不随重放追加记录，任意回执都能沿链连续核到。

此外，每次词典发布与回滚会通过临时文件 + `fsync` + `os.replace` 原子写入 JSON 清单快照至 `manifest_dir`。

## 3. HTTP JSON API 规范

服务由 `rx_synonym_router.api` 基于 Python 3.11 `http.server.ThreadingHTTPServer` 暴露，默认容器监听 `0.0.0.0:8000`（Compose 映射宿主机 `18201`）：

| 方法 | 路径 | 说明 | 关键返回状态码 |
| --- | --- | --- | --- |
| `GET` | `/healthz` | 探活、SQLite WAL 模式、已注册版本数与审计链完整性状态 | `200` |
| `GET` | `/routes` | 返回完整路由目录 | `200` |
| `POST` | `/api/rewrite` | 执行患者购药搜索改写、合规仲裁与审计落库；按 `request_id` 幂等 | `200` / `400` / `404` / `409` |
| `GET` | `/api/receipt` | 按 `request_id` 回查唯一回执，附词典版本当前状态与链校验 | `200` / `400` / `404` |
| `POST` | `/api/lexicon/publish` | 发布词典版本并校验生效区间与流量桶重叠 | `201` / `400` / `409` |
| `POST` | `/api/lexicon/rollback` | 回滚指定渠道词典、失效旧缓存并输出影响对账报告 | `200` / `400` / `404` |
| `GET` | `/api/audit` | 按 `version_id` / `action` / `limit` 检索改写回执与缓存统计 | `200` / `400` |

### 3.1 `POST /api/rewrite` 请求与响应摘要

请求体：

```json
{
  "query": "芬必得布洛芬缓释胶囊300mg",
  "user_id": "u-10012",
  "channel": "app_search",
  "request_id": "req-20261204-0001",
  "evaluated_at": "2026-12-01T10:00:00Z"
}
```

响应体包含：`request_id`、`receipt`（含 6 阶段 `lineage`、`idempotency_key` 与 `chain_hash`）、`lexicon`、`dosage`、`expansion`、`compliance`（含 `block_notice` 或 `calibration`）、`query_tree`（含 `must`/`should`/`filter`/`must_not` 与 `dsl`）、`highlights`（原串偏移切片）及 `idempotent_replay`（首次为 `false`，同号重放为 `true`）。

幂等语义：

- 首次携带某 `request_id` 的请求执行完整管道并落唯一回执；同号重试/并发且 `(query, channel)` 一致时，直接从 `outcome_json` 快照返回首次结果，`idempotent_replay=true`，不新增回执、不重算管道。
- 同号但 `query` 或 `channel` 不同 → `409 IDEMPOTENCY_REQUEST_CONFLICT`，响应 details 带已提交回执号，首张回执不被覆盖。
- 未显式传 `request_id` 时服务端生成一次性 ID，不参与跨请求重放。

### 3.2 `GET /api/receipt` 回查摘要

`GET /api/receipt?request_id=req-20261204-0001` 返回：

```json
{
  "receipt": { "request_id": "...", "receipt_id": "...", "lexicon_version_id": "...", "chain_hash": "..." },
  "lexicon_status": "ACTIVE",
  "decision_valid": true,
  "replay": true,
  "chain_verified": true
}
```

- 每个 `request_id` 至多匹配一张回执；不存在时返回 `404 RECEIPT_NOT_FOUND`。
- `lexicon_status` 取自版本表当前状态：回滚后为 `ROLLED_BACK` 且 `decision_valid=false`，表示该结论基于已撤词典，但其回执与哈希链保持原样、不可改写。

### 3.3 错误码映射

- `LEXICON_WINDOW_OVERLAP` / `IDEMPOTENCY_REQUEST_CONFLICT` → HTTP `409 Conflict`
- `LEXICON_VERSION_NOT_FOUND` / `RECEIPT_NOT_FOUND` → HTTP `404 Not Found`
- `QUERY_VALIDATION_ERROR` / `MISSING_FIELD` / `INVALID_JSON` / `INVALID_PARAM` → HTTP `400 Bad Request`

## 4. CLI 命令规范

通过 `PYTHONPATH=src python3 -m rx_synonym_router.cli <subcommand>` 调用，所有子命令输出标准 JSON：

- `demo`：隔离临时库跑通基线 v1 + 灰度 v2 发布、6 条常规购药查询改写、灰度命中验证、回滚对账与哈希链校验。
- `degraded`：隔离临时库验证窗口重叠拒绝（TRAP-25）、全角合字与 Emoji 偏移对齐（TRAP-45）、重复词泛洪剪枝（TRAP-49）、麻醉/精神药高优拦截（TRAP-19）及未知编码 OOD 拒识（TRAP-44）。
- `publish --file <json>`：发布词典版本至指定 SQLite DB。
- `rollback --channel <ch> --target-version <vid>`：回滚渠道并输出对账明细。
- `rewrite --query <q> [--user-id <u>] [--channel <ch>] [--request-id <rid>] [--at <iso>]`：单条查询实时改写；显式 `--request-id` 启用幂等，重复提交同号回放首张回执。
- `receipt --request-id <rid>`：按请求号回查唯一回执，含 `lexicon_status` / `decision_valid` / `chain_verified`。
- `audit [--version-id <vid>] [--action <act>] [--limit <n>]`：检索审计回执并验证哈希链。

## 5. 配置项（`configs/rx_policy.json`）

- `tokenizer`：查询最大字符数、零宽字符剥离、ASCII 大小写折叠与化学编码连字符保留开关。
- `dosage`：单次剂量异常上限（`max_single_mg`）、复方浓度解析开关。
- `expander`：LRU 缓存容量、每等价类最大展开别名数。
- `compliance`：校准温度 `calibration_temperature`、OOD 置信度阈值、词典覆盖率下限与动作优先级权重表。
- `beam_rewriter`：束宽 `beam_width`、全局展开词数预算 `max_expanded_terms`、单子句长度上限 `max_clause_length`、重复 n-gram 阶数与惩罚系数。
