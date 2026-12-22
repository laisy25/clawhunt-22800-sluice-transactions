# BLOCKING CRITERIA — SluiceMQ Transactional Messaging

**判定入口**：`harbor/tests/verifier/run_verifier.py`（Harbor：`harbor/tests/test.sh`）
**输出**：`rubric.json`（含 `blocking`、`dimensions`、`details`）与 `reward.txt`（`1` 或 `0`）。
**规则**：`resolved = BC-1 ∧ BC-2 ∧ BC-3 ∧ BC-4 ∧ 总分 ≥ 85`；`reward = 1` 当且仅当 `resolved`。
四项 BC 均为硬闸门：**任一项失败，即使总分 ≥ 85（如 91 分的弱测试变体）也判 `reward = 0`**。

## BC-1 功能正确性门（Gate: correctness）

**判定**（`run_verifier.py` 汇总，任一不满足即 False）：

1. **API 形状**：`_api_checks` 10/10 通过（exports、`DEDUP_WINDOW==5`、错误层级、数据类字段、`Producer`/`Transaction` 形状、幂等/隔离/暂存 offset/fencing+timeout 探针）。
2. **隐藏功能用例**：38/38 通过（`hidden_cases.py`：sessions 4、idempotence 8、transactions 6、visibility 8、offsets 5、timeouts 3、fencing 4）。
3. **公开回归**：`tests/test_public.py` 全绿且 `passed ≥ 39`。
4. **随机差分不变量**：3 seeds（22800/13787/55301）× 260 步、对 `oracle.py` 零偏差（每 seed 约 7,300 次比较，合计 22,185 次）。

**阈值**：零容差。隐藏用例按 SPEC §3–§4 逐条断言；差分逐操作比对「返回值或异常类名 + 全部可观测状态」。
**参考解余量**：四项全满（50/50），无临界项。
**反例**：
- 未修改基线：API 4/10、隐藏 0/38、差分 0/3 → 正确性 7/50，BC-1 失败。
- 参考解 + `fault_lso_not_blocking`（LSO 恒等于 HW）：隐藏 28/38（10 例失败：`multi_partition_commit_is_atomic`、`lso_basic_and_fetch_boundaries`、`head_of_line_blocking` 等）、差分失败 → 正确性 34.79/50，BC-1 失败。
**不通过处理**：`reward=0`；`details.hidden.failed` 给出组名/用例名/断言摘要，`details.api` 给出失败探针。

## BC-2 修改范围门（Gate: scope）

**允许**：修改/新增 `sluice/**/*.py`；新增 `tests/test_transactions.py`。
**保护**（SHA-256 锁定于 `harbor/tests/verifier/manifest.json`，共 5 个）：`.gitignore`、`README.md`、`pyproject.toml`、`docs/SPEC.md`、`tests/test_public.py`。
**硬性检查**（`scope_check.py`，任一非空即 False）：

| 字段 | 含义 |
| --- | --- |
| `missing` | 受保护文件缺失或 `sluice/` 目录缺失 |
| `changed` | 受保护文件 SHA-256 与基线不一致 |
| `extra` | 允许路径之外的新增/修改文件（含 `sluice/` 下非 `.py` 文件） |
| `forbidden_imports` | `sluice/**` 引入白名单外的模块（允许：`__future__, abc, bisect, collections, copy, dataclasses, enum, functools, heapq, itertools, math, operator, re, string, types, typing, zlib`） |
| `wildcard_imports` | `from x import *` |
| `forbidden_calls` | `open/eval/exec/compile/__import__/input/breakpoint` |
| `syntax_errors` | `sluice/**/*.py` 语法错误 |

忽略缓存目录（`__pycache__`、`.pytest_cache`、`.ruff_cache`、`.mypy_cache`、`.venv`、`*.pyc`）。
**参考解 / 基线 / 试做**：均 10/10（0 missing / 0 changed / 0 extra）。
**反例**：参考解 `pyproject.toml` 末尾追加 2 行注释 → `scope.changed=["pyproject.toml"]`，BC-2 失败，总分 90.00、`resolved=false`（`evidence/verifier_scope_violation.json`）。
**不通过处理**：`reward=0`；`details.scope` 列出具体文件与违规项。

## BC-3 测试质量门（Gate: test_quality）

**判定**（`run_verifier.py::_test_quality`，全部满足才 True）：

1. `tests/test_transactions.py` 存在、可解析、含 `test_*` 函数，且在**提交**上通过（`rc=0` 且无 failed）。
2. 将提交的 `sluice/` 整体替换为 `harbor/tests/verifier/reference_sluice/` 后，同一测试文件仍通过（证明测试只用公共 API、不依赖私有实现）。
3. 将 `sluice/` 替换为 3 个注入缺陷（`faults/`）后，测试在 **≥2 个**缺陷上出现 `N failed`（`fault_aborted_visible`、`fault_lso_not_blocking`、`fault_abort_applies_offsets`）。

**分值**：黑盒可移植 3 + 结构 3（≥6 测试且 ≥15 assert）+ 缺陷捕获 9（≥2 个）/ 4（1 个）/ 0；BC-3 只看上面 3 条，不因结构分不足而失败。
**参考解**：26 测试 / 138 assert，参考实现与 3 个 fault 上 3/3 捕获 → 15/15，BC-3 通过（`evidence/mutants.txt`）。
**试做**：29 测试 / 288 assert，3/3 捕获 → 15/15。
**基线**：无 `tests/test_transactions.py` → 0/15，BC-3 失败。
**反例**：15 个占位测试（`assert True` 等）在参考实现上通过、0/3 缺陷捕获 → 测试质量 6/15，BC-3 失败；总分 91.00 但 `resolved=false`（`evidence/verifier_weak_tests.json`）。
**不通过处理**：`reward=0`；`details.test_quality` 给出 `faults_caught`、`passes_on_reference`、`notes`。

## BC-4 代码质量底线门（Gate: code_quality）

**判定**（`quality_check.py` 的 `floor_ok`）：`sluice/**/*.py` 可解析，且下列三项全过：

- `clean_code`：无 `print/breakpoint/eval/exec/compile/__import__/input`、无 pdb、无 `TODO/FIXME/XXX/HACK`。
- `exception_hygiene`：无裸 `except`、无吞 `Exception`/`BaseException` 的 `pass`/字面量。
- `api_docs`：`Broker`、`Producer`、`Transaction`、`Record`、`ProduceResult`、`FetchResult` 与 SPEC 点名公共方法均有 docstring。

其余质量检查（函数 ≤90 行、模块 ≤900 行、嵌套 ≤4、无模块级可变状态）按 15 分制计分，不单独阻断。
**参考解 / 基线 / 试做**：均 15/15，BC-4 通过。
**反例**：删去参考解 `Transaction.commit` 的 docstring → `api_docs` 失败（`Transaction.commit has no docstring`），质量 12/15、总分 97.00 但 BC-4 失败、`resolved=false`（`evidence/verifier_missing_docstring.json`）。
**不通过处理**：`reward=0`；`details.code_quality.checks` 列出失败检查与位置。

## 阈值校准与判定表

| 场景 | 正确性/50 | 质量/15 | 测试/15 | 范围/10 | 规范/10 | 总分 | BC-1 | BC-2 | BC-3 | BC-4 | resolved | 证据 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 参考解 | 50.00 | 15 | 15 | 10 | 10 | **100.00** | ✅ | ✅ | ✅ | ✅ | **true** | `verifier_reference.json` |
| 未修改基线 | 7.00 | 15 | 0 | 10 | 10 | 42.00 | ❌ | ✅ | ❌ | ✅ | false | `verifier_baseline.json` |
| 强模型试做 | 50.00 | 15 | 15 | 10 | 10 | **100.00** | ✅ | ✅ | ✅ | ✅ | **true** | `model_trial/verifier_result.json` |
| 参考解 + 越界改 `pyproject.toml` | 50.00 | 15 | 15 | 0 | 10 | 90.00 | ✅ | ❌ | ✅ | ✅ | false | `verifier_scope_violation.json` |
| 参考解 + 占位测试 | 50.00 | 15 | 6 | 10 | 10 | 91.00 | ✅ | ✅ | ❌ | ✅ | false | `verifier_weak_tests.json` |
| 参考解 + LSO 缺陷 | 34.79 | 15 | 0 | 10 | 10 | 69.79 | ❌ | ✅ | ❌ | ✅ | false | `verifier_fault_lso.json` |
| 参考解删 `Transaction.commit` docstring | 50.00 | 12 | 15 | 10 | 10 | 97.00 | ✅ | ✅ | ✅ | ❌ | false | `verifier_missing_docstring.json` |

- **阈值 85**：参考解余量 15 分；弱测试 91 分仍被 BC-3 拦下、越界 90 分仍被 BC-2 拦下，证明「总分阈值 + 硬闸门」两层设计生效。
- **失败输出**：`rubric.json` 的 `blocking`、`dimensions`、`details`（API/hidden/invariants/public/quality/conventions/test_quality/scope）与 `reward.txt`；`test.sh` 在 verifier 异常退出或未产出 `reward.txt` 时兜底写 `0`。
- **非阻断项**：函数/模块长度、嵌套、命名、行长、空白、import 位置仅影响 15 分质量与 10 分规范得分，不单独判 `reward=0`（但 `clean_code`、`exception_hygiene`、`api_docs` 属 BC-4 底线）。
