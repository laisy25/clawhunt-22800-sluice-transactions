# ClawHunt #22800 · SluiceMQ 事务消息 · Feature Implementation（消息中间件·专家）题包

**一句话选题**：在一个可运行的内存分区消息代理 **Sluice** 上实现「幂等生产者 + 多分区原子事务 + 暂存 offset 原子提交 + `read_committed` 隔离与 last stable offset（LSO）+ 超时 + epoch fencing」六件事；交付任务/环境/参考解/100 分可执行 Rubric/4 条 Blocking Criteria/38 例隐藏验收 + 随机差分 + 3 个注入缺陷 + 强模型试做判分。

- **交付仓库**：https://github.com/laisy25/clawhunt-22800-sluice-transactions （public，tag `v1.0`）
- **交付形式**：一道完整的「消息中间件 · Feature Implementation · 专家」题（Harbor 1.4 格式），不是业务系统
- **来源与授权**：全部原创；无第三方代码/数据/素材/真实用户数据；代码 MIT、文档 CC BY 4.0、合成数据与试做输出 CC0（见 `SOURCES_AND_LICENSES.md`）
- **环境**：Python ≥3.10（本机 3.14 / 镜像 3.12）、pytest 9.2.0、ruff 0.17.6；运行期零第三方依赖、无网络
- **工作目录**：`deliveries/clawhunt-22800/`（本仓库）

## 一、验收对照（客户 4 条）

| 验收原文 | 交付物 | 证据 / 判分 |
| --- | --- | --- |
| 1. 一道完整的「消息中间件·Feature Implementation」题：任务、环境、参考解、Rubric、Blocking Criteria 齐全 | `TASK.md` / `harbor/instruction.md`（任务）；`harbor/environment/`（Dockerfile + starter：Sluice 基线 + 39 公开测试 + `docs/SPEC.md`）；`harbor/solution/`（参考解 + 26 项回归 + `solve.sh`）；`RUBRIC.md`；`BLOCKING_CRITERIA.md`；`harbor/tests/`（Harbor 入口 + 隐藏 38 例 + 独立 oracle + 随机差分 + 3 fault + 质量/规范/范围检查） | 参考解 verifier **100.00/100、resolved=true**（`evidence/verifier_reference.json`）；基线 **42.00/100、reward=0**；`evidence/tests.txt` 39 + 26 = **65 passed**、ruff 通过 |
| 2. Rubric 准确可执行，覆盖代码质量、测试质量、修改范围、代码规范 | `RUBRIC.md` 5 维 100 分：正确性 50（API 5 + 隐藏 35 + 公开 5 + 差分 5）/ **代码质量 15** / **测试质量 15** / **修改范围 10** / **代码规范 10**；`quality_check.py`、`_test_quality + faults/`、`scope_check.py`、`style_check.py` 全部可执行 | 参考解 100；基线 42；强模型试做 100；反例：越界改 `pyproject.toml` 90（BC-2 fail）、占位测试 91（BC-3 fail）、LSO 缺陷 69.79（BC-1 fail）、删 docstring 97（BC-4 fail）——见 `evidence/verifier_*.json` |
| 3. 附至少一个主流强模型试做结果（输出与判分） | `MODEL_TRIAL.md`、`evidence/model_trial/`：题面、模型报告、提交代码/diff/清单、判分 JSON、来源锚点 | DeepSeek V4.1 Flash（agent 模式，约 17 分钟）：68 passed / ruff 通过（自报+复跑）；隐藏判分 **100.00/100、resolved=true**：隐藏 38/38、差分 3/3（22,185 检查）、测试 29/288/3-3、范围 0 changed/extra |
| 4. 附来源与授权说明 | `SOURCES_AND_LICENSES.md`、`LICENSE`（MIT）、`LICENSE-DOCS.md`（CC BY 4.0）、`identify.py`、`evidence/MANIFEST.sha256`、`SHA256SUMS` | 全原创；授权明确覆盖 AI 训练、评测与改写加工；无真实数据/凭证/隐私；`identify.py --check`：35 个既有交付、4,000+ 文件比对，**substantive: 0**（`evidence/identify_check.txt`） |

## 二、题目设计：是什么、难在哪

**Sluice** 是一个单线程、确定性的进程内分区消息代理：topic/partition/append-only log、消费者组 offset、假时钟。starter 只实现基线（produce/fetch/commit_offset/时钟）；`docs/SPEC.md` §3–§4 是权威特性契约，要求实现：

1. **Producer 会话**：`create_producer(transactional, idempotent, producer_id)`；新会话 id 从 1 递增、epoch=0；事务型必须幂等；resume 继承/校验标志、epoch+1、**fence** 旧会话并自动 abort 其活动事务。
2. **幂等生产**：每 `(producer session, topic, partition)` 一个序列；`DEDUP_WINDOW=5` 重放窗口；重复返回原 offset + `duplicate=True` 且不追加；窗口外/跳号 `OutOfOrderSequenceError`；序列按 epoch 重置。
3. **事务**：`begin_transaction(timeout_ms)` → `Transaction{produce, send_offsets, commit, abort}`；记录先 `pending` 后 `committed/aborted`；单 producer 同时仅一个活动事务；状态机错误精确到 `InvalidTransactionStateError` / `TransactionTimeoutError` / `ProducerFencedError`。
4. **可见性与 LSO**：`last_stable_offset = min(各活动事务在该分区的首个 offset)`，无活动事务时等于 high watermark；`read_committed` 跳过 aborted、**不返回 ≥ LSO 的记录**（含「后提交但被先前未决事务队头阻塞」的记录），并保持 `next_offset`/`max_records`/`max_bytes` 语义。
5. **原子 offset**：`send_offsets` 暂存（调用时校验、同键 last-wins）；`commit` 与记录一起生效；abort/超时/fence 全部丢弃；已提交 offset 不可见直到 commit。
6. **超时与 fencing**：`deadline = started_at + timeout_ms`，`advance_time` 后 `deadline <= now` 即过期（边界含等号）；过期/接管后旧事务 `commit` 抛对应错误、不产生任何可见效果。
7. **细节与不变量**：扫描/校验优先级、失败调用不改状态、round-robin 只在实际追加后前进、`read_uncommitted` 的 `last_stable_offset` 字段、fenced 后已提交事务的 `commit` 仍报 `ProducerFencedError`、abort 幂等等（见 SPEC §3.8、§4 I1–I8）。

**为什么算专家难度**：状态空间是「会话 epoch × 序列游标 × 事务状态 × 每条记录的可见性 × 每分区未决首偏移 × 暂存 offset × 假时钟」的乘积；LSO 队头阻塞、abort 跳过与 `next_offset`、超时边界、fencing 与状态错误优先级、`send_offsets` 校验 vs 暂存、以及「新测试必须在任意合规实现上通过且抓住注入缺陷」的黑盒测试要求，都是容易写错且隐藏用例会逐条打中的点。基线 42/100；LSO 单点缺陷即掉到 69.79。

**规模**：starter `sluice/` 5 文件（broker 351 行、transaction 骨架 100 行）；参考解 broker 809 行 + transaction 226 行 + 26 项回归（138 assert）；隐藏 38 例 + 3 seeds × 260 步差分；3 个注入缺陷各 1 处语义改动。

## 三、目录结构

```
clawhunt-22800/
├── README.md                    本文件
├── TASK.md                      题面（= harbor/instruction.md）
├── MODEL_TRIAL.md               强模型试做摘要
├── RUBRIC.md                    100 分 5 维可执行 Rubric
├── BLOCKING_CRITERIA.md         4 条硬闸门 + 阈值校准 + 反例判定表
├── SOURCES_AND_LICENSES.md      来源、授权、可追溯性与未实跑项
├── LICENSE / LICENSE-DOCS.md    MIT（代码）/ CC BY 4.0（文档）
├── identify.py                  内容指纹 + 跨交付去重
├── pytest.ini                   包级测试配置（testpaths=tests）
├── tests/test_package.py        包级验收（四部分/Manifest/Rubric/证据/试做/授权/反例）
├── scripts/                     run_local_check / check_mutants / make_faults /
│                                make_manifest / make_evidence_manifest / make_sha256sums
├── evidence/                    实跑证据（INDEX.md 索引 + MANIFEST.sha256）
│   ├── tests.txt                参考解 39 + 26 = 65 passed 与 ruff
│   ├── mutants.txt              3 个注入缺陷均被参考测试捕获（3/3）
│   ├── verifier_{reference,baseline}.json/.txt 与 reward_*/
│   ├── verifier_{scope_violation,weak_tests,fault_lso,missing_docstring}.json
│   ├── model_trial/             试做：prompt/report/provenance/submission/判分
│   ├── identify*.txt            指纹与去重
│   └── MANIFEST.sha256 / package_tests.txt
└── harbor/                      Harbor 1.4 题包
    ├── task.toml / instruction.md
    ├── environment/Dockerfile + workspace/（starter）
    ├── solution/                solve.sh + sluice/ + tests/test_transactions.py
    └── tests/                   test.sh + verifier/（run_verifier、hidden_cases、
                                 invariants、oracle、faults/、reference_sluice/、
                                 manifest.json、quality/style/scope_check）
```

## 四、本机实测（Windows 11 x64 / Python 3.14.0 / 单线程）

| 场景 | 正确性/50 | 质量/15 | 测试/15 | 范围/10 | 规范/10 | 总分 | resolved |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 参考解 | 50.00 | 15 | 15 | 10 | 10 | **100.00** | **true** |
| 未修改基线 | 7.00 | 15 | 0 | 10 | 10 | 42.00 | false |
| 强模型试做（DeepSeek V4.1 Flash） | 50.00 | 15 | 15 | 10 | 10 | **100.00** | **true** |
| 参考解 + 越界改 `pyproject.toml` | 50.00 | 15 | 15 | 0 | 10 | 90.00 | false（BC-2） |
| 参考解 + 占位测试 | 50.00 | 15 | 6 | 10 | 10 | 91.00 | false（BC-3） |
| 参考解 + LSO 缺陷 | 34.79 | 15 | 0 | 10 | 10 | 69.79 | false（BC-1/BC-3） |
| 参考解删 `Transaction.commit` docstring | 50.00 | 12 | 15 | 10 | 10 | 97.00 | false（BC-4） |

- 参考解：隐藏 38/38、公开 39/39、差分 3/3 seeds（22,185 次比较）、API 10/10、3/3 缺陷；`tests.txt` = 39 + 26 = **65 passed**；`ruff` 通过；`mutants.txt` = **3/3 caught**。
- 基线：API 4/10、隐藏 0/38、差分 0/3，公开 39 全过；无 `tests/test_transactions.py`。
- 试做：29 测试 / 288 assert / 3/3 缺陷；隐藏 38/38；差分 3/3；0 changed / 0 extra；`trial.diff` 仅 3 文件。
- 阈值：`resolved = BC-1 ∧ BC-2 ∧ BC-3 ∧ BC-4 ∧ 总分 ≥ 85`；阈值 85 留 15 分余量，同时 91/90/97 的反例说明硬闸门独立生效。

## 五、复跑

```bash
# 0) 包级验收（四部分/Manifest/Rubric/证据/试做/授权/反例；约 10 s）
python -m pytest -q

# 1) 一键全量：参考解+基线判分、3 fault、差分、identify、包级验收、SHA256SUMS（约 40 s）
python scripts/run_local_check.py

# 2) 参考解工作区（临时副本）
cp -r harbor/environment/workspace /tmp/sluice-ref
cp -r harbor/solution/sluice/. /tmp/sluice-ref/sluice/
cp harbor/solution/tests/test_transactions.py /tmp/sluice-ref/tests/
cd /tmp/sluice-ref && python -m pytest -q && python -m ruff check sluice tests

# 3) 隐藏 verifier（对任意提交；与 Harbor tests/test.sh 同一入口）
python harbor/tests/verifier/run_verifier.py --submission /tmp/sluice-ref \
  --out /tmp/rubric.json --reward-dir /tmp/reward

# 4) 参考测试对 3 个注入缺陷
python scripts/check_mutants.py

# 5) Harbor（需 Docker；本机未实跑，见下）
harbor run -p harbor -a oracle
harbor run -p harbor -a <agent> -m <model>
```

依赖：Python ≥3.10、pytest、ruff（本机 3.14 / 9.2.0 / 0.17.6；Harbor 镜像 `python:3.12-slim` + `pytest==9.2.0` + `ruff==0.17.6`，`network_mode="no-network"`，`workdir="/app"`）。

### 验收方一步判定（4 条验收各一条命令 + 期望输出）

| 验收 | 一步命令 | 期望输出（本机实测） |
| --- | --- | --- |
| 1. 完整题（任务/环境/参考解/Rubric/Blocking） | `python -m pytest -q` | 包级验收全部通过；`evidence/verifier_reference.json`：`rubric_score=100.0`、`resolved=true`、`hidden.failed=[]` |
| 2. Rubric 可执行（代码质量/测试质量/修改范围/代码规范） | `python scripts/run_local_check.py` | 参考解 100.00 / 基线 42.00 / faults 3/3 / identify substantive 0；`evidence/verifier_{scope_violation,weak_tests,fault_lso,missing_docstring}.json` 为四个硬闸门反例 |
| 3. 强模型试做（输出+判分） | `python -m pytest -q -k "model_trial or evidence"` | `2 passed`；`evidence/model_trial/verifier_summary.txt`：`rubric=100.00/100 resolved=True reward=1`；`submission/trial.diff` 3 文件 |
| 4. 来源与授权 | `python identify.py --check` 与 `python -m pytest -q -k "sources or manifest"` | `no substantive overlap`、`substantive: 0`；`1 passed`；`SHA256SUMS` / `evidence/MANIFEST.sha256` 锁定全部文件 |

**版本锁定**：本仓库以 tag **`v1.0`** 标识本次交付（`git rev-parse v1.0`）；`SHA256SUMS` 为全仓文件 SHA-256 清单，`evidence/MANIFEST.sha256` 为 evidence 清单。**工作量与交付口径**：⑥ 的 2.16 人日是**已累计完成**的工作量（题目/基线/隐藏验收/参考解/试做/反例/证据/发布，题包与证据随本仓库即交）；⑦ 的「中标后 1 天内」指打包移交 + 1 轮小改的交付窗口，二者不冲突。

## 六、Harbor 打包与未实跑项（如实）

- 按 Harbor 1.4 公开 schema 组织：`instruction.md`、`task.toml`、`environment/Dockerfile` + `workspace/`、`solution/solve.sh`、`tests/test.sh`（→ `/logs/verifier/reward.txt` 与 `rubric.json`；shared verifier 模式，在 `/app` 上判分）。
- **本机未安装 Docker**：`Dockerfile` 构建、`harbor run`、Linux 容器内 `test.sh` 的路径与权限**未实跑**；本地等价验证用同一个 `run_verifier.py` 在 Windows/Python 3.14 上完成（`evidence/` 全部实跑）。`task.toml` 按 Harbor 1.4 文档填写，首次接入建议先 `harbor run -p harbor -a oracle` 冒烟。
- 强模型试做未走 Harbor 容器（在隔离目录用同一 starter + 题面完成，由同一 verifier 判分）；详见 `MODEL_TRIAL.md` 与 `SOURCES_AND_LICENSES.md` §6。
- 单模型试做：仅 DeepSeek V4.1 Flash（网关其他强模型不可用），单次运行，未做多模型难度曲线。

## 七、已知局限与边界

- **单题**：客户「分布广」是组合层面需求；本单按 #22800 只交「消息中间件 · Feature Implementation · 专家」一题。
- **单模型试做**：仅 DeepSeek V4.1 Flash 一次运行（约 17 分钟，满分）；与判分器同属 DeepSeek 家族；自报的 40×800 自建 oracle 差分与 10 个自造变异体无法独立复核，已如实标注为模型自报。
- **未规定边界**：`next_sequence` 在「非幂等 + 未知分区」同时发生时报 `ValueError`（先 mode 后 topic），SPEC §3.8 未单列该组合；`round_robin` 计数时机在试做后已写清为「实际追加后前进」并新增隐藏例。
- **隐藏覆盖**：38 例 + 随机差分覆盖 SPEC §3–§4 主要规则与交互，不声称穷举所有非法输入组合。
- **运行环境**：仅在 Windows 11 / Python 3.14 本机实跑；未在 Linux 容器、Python 3.10–3.13 全版本实测（代码只用 ≥3.10 语法与标准库）。
- **反例工作区**：四个反例（scope/weak/fault/nodoc）的控制副本在 `clawhunt-mcp/tmp/22800/` 临时构建，交付时不随包携带；判分 JSON 与 reward 落盘在 `evidence/`。

## 八、来源与授权（摘要）

- 题面、规格、基线、参考解、隐藏用例、独立 oracle、随机差分、3 个注入缺陷、verifier、Rubric、Blocking、文档、证据**全部原创**；未使用第三方代码/数据/图片/模型/真实用户数据；无凭证/隐私；试做产出为 DeepSeek 模型在本题面下的输出，不含第三方内容。
- 授权：代码 **MIT**（`LICENSE`）；文档/题面/Rubric/Blocking/证据叙述 **CC BY 4.0**（`LICENSE-DOCS.md`）；合成数据、判分输出与试做输出 **CC0 1.0**。明确覆盖 **AI 模型训练、评测、微调与改写加工**、商业使用与再分发（署名即可）。
- 可追溯：`python identify.py` 内容指纹；`evidence/MANIFEST.sha256`；`identify.py --check` 与 35 个既有交付、4,000+ 文件比对 **0 实质重复**（`evidence/identify_check.txt`）。
- 详见 `SOURCES_AND_LICENSES.md`；全部实跑原始输出见 `evidence/INDEX.md`。
