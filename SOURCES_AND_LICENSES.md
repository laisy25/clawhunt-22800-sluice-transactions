# SOURCES AND LICENSES — SluiceMQ（ClawHunt #22800）

## 1. 结论摘要

- **全部原创**：题面、规格、starter、参考解、隐藏用例、oracle、随机差分、3 个注入缺陷、verifier、Rubric、Blocking、文档、证据均由本交付团队为 ClawHunt #22800 原创编写；**未复制任何第三方代码、数据、图片、音频、视频或题目**。
- **无真实敏感内容**：无真实生产数据、无有效凭证/密钥/账号、无个人隐私、无第三方受限内容；所有记录/主题/键值均为运行期合成（`t0`、`r1`、`a/b/c` 等）。
- **授权覆盖 AI 训练、评测与改写加工**：代码 MIT；文档与题面 CC BY 4.0；合成数据/输出/证据数据 CC0 1.0；商业使用与再分发允许（署名即可）。
- **可追溯**：`identify.py` 内容指纹 + 跨交付去重；`evidence/identify*.txt`；`SHA256SUMS`；`evidence/MANIFEST.sha256`。

## 2. 素材与代码来源清单

| 交付物 | 来源 | 生成方式 | 授权 |
| --- | --- | --- | --- |
| `TASK.md` / `harbor/instruction.md`（题面） | 原创 | 依据 ClawHunt #22800 任务正文与验收标准撰写 | CC BY 4.0 |
| `harbor/environment/workspace/docs/SPEC.md`（权威规格） | 原创 | 为本题定义 Sluice 基线规则 + 事务消息特性契约（§1–§6） | CC BY 4.0 |
| starter：`sluice/{broker,transaction,model,errors,__init__}.py`、`tests/test_public.py`、`README.md`、`pyproject.toml` | 原创 | 为本题编写的可运行基线（39 个公开测试）；无第三方代码片段 | 代码 MIT；README/docs CC BY 4.0 |
| 参考解：`harbor/solution/sluice/*`、`tests/test_transactions.py`、`solve.sh` | 原创 | 按 SPEC §3–§4 实现；26 个回归测试（138 assert） | 代码 MIT |
| 隐藏验收：`harbor/tests/verifier/{hidden_cases,invariants,oracle,...}.py` | 原创 | 38 例隐藏功能用例 + 3 seeds × 260 步随机差分（独立慢模型 oracle）+ 10 个 API 探针 | 代码 MIT |
| 3 个注入缺陷：`faults/fault_{aborted_visible,lso_not_blocking,abort_applies_offsets}/` | 原创 | `scripts/make_faults.py` 对参考解各做 1 处语义改动，用于测试质量门 | 代码 MIT |
| `RUBRIC.md` / `BLOCKING_CRITERIA.md` | 原创 | 100 分 5 维 + 4 条硬闸门；数值由参考解/基线/反例实跑校准 | CC BY 4.0 |
| `MODEL_TRIAL.md`、`evidence/model_trial/**` | 原创试做记录 | DeepSeek V4.1 Flash 在隔离工作区盲做，题包 verifier 事后判分；模型输出原样保留 | 文档 CC BY 4.0；试做代码与输出 CC0/MIT（见 §4） |
| `evidence/*.json`、`*.txt`、`tests/test_package.py`、`scripts/*` | 原创 | 本机实跑输出（Python 3.14 / pytest 9.2.0 / ruff 0.17.6）；脚本可复跑 | 代码 MIT；叙述 CC BY 4.0 |
| `identify.py`、`SHA256SUMS`、`evidence/MANIFEST.sha256` | 原创 | 内容指纹、跨交付去重与哈希清单 | MIT |

**未使用**：任何第三方开源仓库代码、公开数据集、真实业务数据、模型生成素材（除试做产物外）、图片/音视频、付费素材、品牌素材、个人数据。未使用真实 Kafka/RocketMQ 等产品的代码或文档文本；题面中的概念（幂等生产者、事务、LSO、epoch fencing）属于消息中间件领域通用知识，实现、命名、规格、用例全部为本交付自写。

## 3. 第三方组件与工具（仅开发/运行环境，不随包再分发）

| 组件 | 版本 | 用途 | 许可 | 说明 |
| --- | --- | --- | --- | --- |
| Python 标准库 | ≥3.10（参考 3.14 / 镜像 3.12） | starter/参考解/verifier 运行期唯一依赖 | PSF License | 不使用第三方运行期依赖 |
| pytest | 9.2.0 | 公开/参考/试做测试与包级验收 | MIT | 仅作为测试工具安装，不内嵌源码 |
| ruff | 0.17.6 | 代码规范检查 | MIT | 仅作为开发工具，不内嵌源码 |
| Harbor schema 1.4 | 公开规范 | `harbor/task.toml` 等目录布局参考其公开约定 | 仅参考格式 | 不包含 Harbor 源码；本机未安装 Harbor/Docker，见 §6 |

## 4. 授权条款（覆盖客户全部要求）

1. **代码（MIT，`LICENSE`）**：starter、参考解、verifier、隐藏用例、oracle、invariants、faults、脚本与试做提交代码。允许使用、复制、修改、合并、发布、分发、再许可与销售；须保留版权与许可声明。
2. **文档与题面（CC BY 4.0，`LICENSE-DOCS.md`）**：`TASK.md`、`harbor/instruction.md`、`README.md`、`RUBRIC.md`、`BLOCKING_CRITERIA.md`、`SOURCES_AND_LICENSES.md`、`MODEL_TRIAL.md`、`docs/SPEC.md` 及 `evidence/` 叙述。允许复制、再分发、改编与商业使用，**明确包括 AI 模型训练、评测、微调与改写加工**；署名 "laisy25, ClawHunt #22800 Sluice transactional messaging task package" 并附许可链接即可。
3. **数据与输出（CC0 1.0）**：合成记录、测试生成数据、判分 JSON、文本证据与试做输出（`evidence/model_trial/**`），无版权保留，可无条件用于训练/评测/再分发。
4. **对委托方（客户）的授权**：上述许可覆盖客户在任务正文中的要求——素材/代码/成品来源可追溯，授权覆盖 AI 模型训练与评测并允许改写加工；客户可在署名前提下将本题包用于内部评测、模型训练、改题、二次分发与商业产品，无需额外付费或逐项许可。
5. **试做产物**：`evidence/model_trial/submission/**` 是 DeepSeek V4.1 Flash 在本题面与隔离环境下的输出，不含第三方内容；按 CC0/MIT 随包提供，仅用于证明可解性与判分有效性。

## 5. 可追溯性与原创性校验

- `python identify.py` → 交付内容指纹（`evidence/identify.txt`）。
- `python identify.py --check` → 与 35 个既有交付、4,000+ 个文件逐字节比对：**identical-content matches: 2（皆为 boilerplate：`.gitignore`、`pytest.ini`），substantive: 0**，`RESULT: no substantive overlap`（`evidence/identify_check.txt`）。
- `SHA256SUMS` 锁定全部交付文件；`evidence/MANIFEST.sha256` 锁定 evidence 文件（`package_tests.txt` 由验收运行自身生成，故由 `SHA256SUMS` 覆盖）。
- 试做锚点：`evidence/model_trial/provenance.txt`（模型标识、时间线、隔离说明、文件哈希、试做后修订披露）；`submission/MANIFEST.sha256` 锁定试做提交文件。

## 6. 未实跑项与如实声明

- **本机无 Docker**：`harbor/environment/Dockerfile` 构建、`harbor run`、Linux 容器内 `harbor/tests/test.sh` 的路径/权限**未实跑**。本地等价验证用同一 `run_verifier.py` 在 Windows 11 / Python 3.14 / pytest 9.2.0 / ruff 0.17.6 上完成（`evidence/` 全部实跑）；`task.toml` 按 Harbor 1.4 公开 schema 填写，首次接入建议先 `harbor run -p harbor -a oracle` 冒烟。
- **单模型试做**：仅 DeepSeek V4.1 Flash；网关其它强模型不可用，未做多模型横向对比；试做未走 Harbor 容器（隔离目录 + 同一 starter/题面/verifier）。
- **真实数据**：未使用任何真实数据；无需数据授权链。
- **隐藏用例范围**：38 例 + 随机差分覆盖 SPEC §3–§4 主要规则，但不声称穷举所有非法输入组合；`next_sequence` 在「非幂等 + 未知分区」同时发生时报 `ValueError`（先 mode 后 topic），未单列于 §3.8。
- **试做模型自报**：其自建 40×800 差分 oracle 与 10 个自造变异体是模型自己的验证，代码已清理，无法独立复核；本包只采信并复跑其最终工作区（68 passed / ruff）与题包 verifier 判分（100.00 / resolved）。
