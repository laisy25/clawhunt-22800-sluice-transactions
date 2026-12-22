# RUBRIC — SluiceMQ Transactional Messaging（100 分制，可执行）

**题包**：ClawHunt #22800 · 消息中间件 · Feature Implementation · 专家
**评分器**：`harbor/tests/verifier/run_verifier.py`（Harbor 入口 `harbor/tests/test.sh`）
**总分**：100 分；`resolved = true`（`reward = 1`）当且仅当 **BC-1 ~ BC-4 全过** 且 **总分 ≥ 85**（`hidden_spec.RESOLVE_SCORE = 85.0`）。
**原则**：全部维度由确定性脚本判定，无人工打分；隐藏用例只经 `sluice` 公共 API 驱动；基线、参考解、强模型试做与 3 个反例均由同一 verifier 实跑（`evidence/`）。

## 0. 维度总览

| # | 维度 | 分值 | 判定模块 | 客户要求覆盖 | 闸门 |
| --- | --- | --- | --- | --- | --- |
| 1 | 功能正确性 | 50 | `run_verifier.py` + `hidden_cases.py` + `invariants.py` | 题目可解、语义正确 | BC-1 |
| 2 | 代码质量 | 15 | `quality_check.py`（7 项 AST/API 检查） | **代码质量** | BC-4（底线） |
| 3 | 测试质量 | 15 | `run_verifier.py::_test_quality` + `faults/` | **测试质量** | BC-3 |
| 4 | 修改范围 | 10 | `scope_check.py`（受保护文件哈希 + 路径/import 白名单） | **修改范围** | BC-2 |
| 5 | 代码规范 | 10 | `style_check.py`（5 项） | **代码规范** | — |

> 客户验收标准的「Rubric 准确可执行，覆盖代码质量、测试质量、修改范围、代码规范」对应维度 2–5；四者都有可执行脚本、明确权重、反例与实测分数。

## 1. 功能正确性 — 50 分（BC-1）

| 分项 | 分值 | 判定 | 参考解 | 基线 |
| --- | --- | --- | --- | --- |
| API 形状 | 5 | 10 个运行时探针（`_api_checks`），按通过比例给分；BC-1 要求 10/10 | 10/10 → 5.0 | 4/10 → 2.0 |
| 隐藏功能用例 | 35 | 38 例，按通过比例给分；BC-1 要求 38/38 | 38/38 → 35.0 | 0/38 → 0.0 |
| 公开回归 | 5 | `tests/test_public.py`，39 项全绿且 ≥39 passed；否则 0 | 39/39 → 5.0 | 39/39 → 5.0 |
| 随机差分不变量 | 5 | 3 seeds × 260 步，对独立慢模型 `oracle.py` 零偏差；BC-1 要求 3/3 | 3/3 → 5.0 | 0/3 → 0.0 |

**API 探针（10）**：exports 与 `DEDUP_WINDOW==5`；错误继承层级；`Record/ProduceResult/FetchResult` 字段与 `TransactionState` 值；`Broker` 默认超时/主题/时钟；`Producer` 形状与默认标志；`Transaction` 生命周期与可见性；幂等序列/重复；`read_committed` 与 LSO；暂存 offset；fencing + timeout。全部由 `run_verifier.py::_api_checks` 在真实 `Broker` 上执行。

**隐藏功能用例（38 例，7 组）** — `hidden_cases.py`，每组逐例独立建 `Broker`：

| 组 | 数量 | 用例名 |
| --- | --- | --- |
| sessions | 4 | `api_surface`、`new_session_flags_and_validation`、`resume_inherits_flags_and_bumps_epoch`、`failed_resume_does_not_fence` |
| idempotence | 8 | `auto_sequence_per_partition`、`explicit_sequence_accepted`、`duplicate_within_window_returns_original`、`window_boundary_and_gap`、`duplicate_does_not_advance_sequence`、`non_idempotent_producer_semantics`、`round_robin_advances_only_on_append`、`independent_producers_and_partitions` |
| transactions | 6 | `lifecycle_and_single_active`、`multi_partition_commit_is_atomic`、`abort_visibility_and_idempotent_abort`、`transaction_produce_validation`、`producer_produce_inside_and_outside_transaction`、`state_error_matrix` |
| visibility | 8 | `lso_basic_and_fetch_boundaries`、`head_of_line_blocking`、`two_open_transactions_commit_orders`、`aborted_prefix_skipped_and_next_offset`、`read_committed_byte_budget`、`lso_with_bounded_fetch`、`lso_is_per_partition_and_topic`、`read_uncommitted_reports_lso` |
| offsets | 5 | `staged_offsets_invisible_until_commit`、`abort_discards_staged_offsets`、`staged_offsets_last_write_wins_and_atomic`、`send_offsets_validation`、`timeout_and_fencing_discard_offsets` |
| timeouts | 3 | `timeout_boundary_exact`、`timeout_override_and_default`、`expiry_is_isolated_per_transaction` |
| fencing | 4 | `takeover_aborts_old_transaction`、`fencing_after_commit_and_sequence_reset`、`takeover_leaves_other_producers_alone`、`multiple_takeovers_and_flag_mismatch` |

**随机差分（`invariants.py` + `oracle.py`）**：`seeds=(22800, 13787, 55301)`，每 seed 260 步，操作分布覆盖 raw produce、新建/接管 producer、幂等 produce（自动/显式/重复/窗口外/跳号）、begin、事务 produce、`send_offsets`、commit、abort、`advance_time`、`next_sequence`、两种隔离 fetch、`fetch_committed`。每步比对：返回结果或异常类名、`high_watermark`、`last_stable_offset`、随机分区多偏移 fetch 的 `(offset,value)`/`next_offset`/`hw`/`lso`、已提交 offset、时钟。参考解与试做各 22,185 次比较零偏差。

**反例**：只实现 `read_committed` 而不做 LSO 拦截（`fault_lso_not_blocking`）→ 隐藏 10/38 失败、差分失败，正确性 34.79/50（`evidence/verifier_fault_lso.json`）；只改 `sluice` 而破坏公开行为 → 公开回归 0 分且 BC-1 失败。

## 2. 代码质量 — 15 分（BC-4 底线）

`quality_check.py` 对 `sluice/**/*.py` 做 AST 检查 + 公共 API docstring 探针：

| 检查 | 权重 | 判定 | 参考解 |
| --- | --- | --- | --- |
| `function_length` | 3.0 | 每个函数 ≤ 90 行 | 通过 |
| `module_length` | 1.5 | 每个模块 ≤ 900 行 | 通过（broker 809 行、transaction 226 行） |
| `nesting_depth` | 1.5 | 控制流嵌套 ≤ 4 | 通过 |
| `clean_code` | 3.0 | 无 `print`/`breakpoint`/`eval`/`exec`/`compile`/`__import__`/`input`、无 pdb、无 `TODO/FIXME/XXX/HACK` | 通过 |
| `exception_hygiene` | 1.5 | 无裸 `except`、无吞 `Exception` 的 `pass`/字面量 | 通过 |
| `api_docs` | 3.0 | `Broker`/`Producer`/`Transaction`/`Record`/`ProduceResult`/`FetchResult` 与 SPEC 点名的公共方法均有 docstring | 通过 |
| `no_global_state` | 1.5 | 无 `global`、无模块级可变状态（大写常量除外） | 通过 |

**BC-4 底线**（不达标直接 `reward=0`）：模块可解析 + `clean_code` + `exception_hygiene` + `api_docs`。其余检查按权重计分但不单独阻断。
反例：参考解删掉 `Transaction.commit` 的 docstring → `api_docs` 0/3、BC-4 失败。参考解 15/15；基线 15/15（starter 本身干净）；试做 15/15。

## 3. 测试质量 — 15 分（BC-3）

`run_verifier.py::_test_quality` 对提交的 `tests/test_transactions.py`：

| 分项 | 分值 | 判定 |
| --- | --- | --- |
| 黑盒可移植性 | 3 | 在提交上通过 **且** 替换成 `reference_sluice/` 后仍通过（只允许公共 API，不得依赖私有实现） |
| 结构 | 3 | ≥6 个 `test_*` 函数且 ≥15 条 `assert` |
| 缺陷捕获 | 9 / 4 / 0 | 在参考实现上注入 3 个隐藏缺陷；测试在 ≥2 个上失败（`N failed`）得 9，恰 1 个得 4 |

**3 个注入缺陷**（`faults/`，均为参考解 `sluice/` 的单点改动）：

| fault | 注入缺陷 | 违反规则 |
| --- | --- | --- |
| `fault_aborted_visible` | `read_committed` 不跳过 aborted 记录，按已提交返回 | SPEC §3.4 / I3 |
| `fault_lso_not_blocking` | `last_stable_offset` 恒等于 high watermark | SPEC §3.4 / I2、I3 |
| `fault_abort_applies_offsets` | `abort`（含超时/fencing）仍应用暂存 offset | SPEC §3.3 / I5 |

**BC-3**：测试文件存在、在提交与参考实现上均通过、捕获 ≥2/3 缺陷。反例：15 个 `assert True` 占位测试 → 结构分 3、缺陷 0、测试质量 6/15、总分 91 但 BC-3 失败 → `reward=0`（`evidence/verifier_weak_tests.json`）。
参考解：26 测试 / 138 assert / 3/3 → 15；试做：29 测试 / 288 assert / 3/3 → 15；基线：无该文件 → 0。

## 4. 修改范围 — 10 分（BC-2）

`scope_check.py`：

- 受保护文件 5 个（SHA-256 锁定于 `manifest.json`）：`.gitignore`、`README.md`、`pyproject.toml`、`docs/SPEC.md`、`tests/test_public.py`；缺失或哈希变化 → 失败。
- 允许修改/新增：`sluice/**/*.py`（仅 `.py`）与 `tests/test_transactions.py`；其它任何新增/改动文件 → `extra` 失败。
- `sluice/**` 只允许纯 Python 白名单 import（`__future__, abc, bisect, collections, copy, dataclasses, enum, functools, heapq, itertools, math, operator, re, string, types, typing, zlib`）；禁止 `open/eval/exec/compile/__import__/input/breakpoint`、通配 import、语法错误。
- 忽略缓存目录（`__pycache__`、`.pytest_cache`、`.ruff_cache`、`.mypy_cache`、`.venv`、`*.pyc`）。

全过 10 分，否则 0 分且 BC-2 失败。参考解 10/10；基线 10/10；试做 10/10（`trial.diff` 仅 3 文件）；反例：在参考解 `pyproject.toml` 追加 2 行注释 → 正确性/测试/质量/规范均满分，修改范围 0、总分 90、`resolved=false`（`evidence/verifier_scope_violation.json`）。

## 5. 代码规范 — 10 分

`style_check.py` 对 `sluice/**/*.py`：

| 检查 | 权重 | 判定 |
| --- | --- | --- |
| `line_length` | 2.5 | 每行 ≤ 100 字符 |
| `whitespace` | 2.0 | 无制表符、无行尾空格、文件以换行结尾 |
| `module_docstrings` | 2.0 | 每个模块有 docstring |
| `naming` | 1.5 | 函数 snake_case（dunder 除外）、类 PascalCase |
| `imports` | 2.0 | import 在文件顶部、无通配 import |

参考解 10/10；基线 10/10；试做 10/10；参考解 `ruff check sluice tests` 通过（pyproject：line-length=100，E/F/W/I）。

## 6. 实测分数与判定（全部可复跑）

| 提交场景 | 正确性 | 质量 | 测试 | 范围 | 规范 | 总分 | BC-1 | BC-2 | BC-3 | BC-4 | resolved | 证据 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 参考解 | 50 | 15 | 15 | 10 | 10 | **100.00** | ✅ | ✅ | ✅ | ✅ | **true** | `verifier_reference.json` |
| 未修改基线 | 7 | 15 | 0 | 10 | 10 | **42.00** | ❌ | ✅ | ❌ | ✅ | false | `verifier_baseline.json` |
| 强模型试做（DeepSeek V4.1 Flash） | 50 | 15 | 15 | 10 | 10 | **100.00** | ✅ | ✅ | ✅ | ✅ | **true** | `model_trial/verifier_result.json` |
| 强模型试做 + 越界改 `pyproject.toml` | 50 | 15 | 15 | 0 | 10 | 90.00 | ✅ | ❌ | ✅ | ✅ | false | `verifier_scope_violation.json` |
| 弱测试（占位 assert） | 50 | 15 | 6 | 10 | 10 | 91.00 | ✅ | ✅ | ❌ | ✅ | false | `verifier_weak_tests.json` |
| 参考解 + LSO 缺陷 | 34.79 | 15 | 0 | 10 | 10 | 69.79 | ❌ | ✅ | ❌ | ✅ | false | `verifier_fault_lso.json` |
| 参考解删 `Transaction.commit` docstring | 50 | 12 | 15 | 10 | 10 | 97.00 | ✅ | ✅ | ✅ | ❌ | false | `verifier_missing_docstring.json` |

## 7. 复跑与验收映射

```bash
cd <repo>
python -m pytest -q                         # 包级验收（四部分/Manifest/Rubric/证据/试做/授权）
python scripts/run_local_check.py           # 参考解/基线/缺陷/差分/identify 全量证据
python scripts/check_mutants.py             # 参考测试对 3 个 fault：3/3 caught
```

| 客户验收 | 对应交付 / 判定 |
| --- | --- |
| 1 一道完整题（任务/环境/参考解/Rubric/Blocking） | `TASK.md`+`harbor/instruction.md`；`harbor/environment/`（Dockerfile + starter）；`harbor/solution/`（参考解 + `solve.sh`）；本文件；`BLOCKING_CRITERIA.md`；`harbor/tests/`；`evidence/verifier_reference.json` = 100.00 / resolved |
| 2 Rubric 准确可执行、覆盖代码质量/测试质量/修改范围/代码规范 | 维度 2–5 分别由 `quality_check.py`、`_test_quality+faults/`、`scope_check.py`、`style_check.py` 实跑；基线与 3 个反例证明有区分度 |
| 3 至少一个主流强模型试做（输出与判分） | `MODEL_TRIAL.md` + `evidence/model_trial/`：DeepSeek V4.1 Flash 约 17 分钟，68 passed / ruff 通过（自报+复跑），隐藏判分 100.00 / resolved |
| 4 来源与授权说明 | `SOURCES_AND_LICENSES.md`、`LICENSE`（MIT）、`LICENSE-DOCS.md`（CC BY 4.0）、`identify.py`、`evidence/identify*.txt` |

**已知边界**：单模型单次试做；未在 Docker/Harbor 容器内实跑（本机无 Docker，已声明）；隐藏用例与随机差分覆盖 SPEC §3–§4 的绝大多数规则，但不声称穷举所有非法输入组合；`next_sequence` 在「非幂等 + 未知分区」同时发生时按先 mode 后 topic 的顺序报 `ValueError`（SPEC §3.8 未单列该组合）。
