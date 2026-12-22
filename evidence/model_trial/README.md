# 强模型试做记录 — SluiceMQ 事务消息 Feature 题

本目录是「主流强模型试做结果（输出与判分）」的原始证据。试做在**隔离工作区**进行：只有 starter 工作区、题面与 `docs/SPEC.md`，没有参考解、隐藏用例、隐藏 oracle、fault 或 verifier；试做模型可自由使用文件/终端工具、自行运行公开测试与 ruff。

## 1. 试做设置

| 项 | 值 |
| --- | --- |
| 模型 | DeepSeek V4.1 Flash（`deepseek-v4.1-flash-agent`，DeepSeek Harness 子代理，带读写/终端工具） |
| 日期 | 2026-12-22 15:52–16:09（约 17 分钟） |
| 环境 | Windows 11 x64、Python 3.14.0、pytest 9.2.0、ruff 0.17.6 |
| 工作区 | `clawhunt-mcp/tmp/22800/trial/workspace`（starter 干净副本 + 题面；与题包 starter 的受保护文件逐字节一致） |
| 题面 | 与 `TASK.md` / `harbor/instruction.md` 一致（`prompt.md` 为下发的题面；另有 `docs/SPEC.md` 在 starter 内） |
| 预算 | 约 35 分钟（实际约 17 分钟） |
| 隔离性 | 参考解（`harbor/solution/`）、隐藏 verifier、隐藏用例、oracle、faults 与 golden 在试做期间均不在试做目录；提示词要求模型只在工作区内读写，禁止访问 `deliveries/`、`state/`、`evidence/` 等目录 |
| 可用模型说明 | 本机网关仅 DeepSeek V4.1 Flash 可用；未能补测 GPT/Claude 等其他强模型 |

## 2. 试做产物（`submission/`）

- `sluice/broker.py`（609 行，26,019 B）：`_Partition` 记录 `pending/committed/aborted` 状态与每事务首偏移索引、`last_stable_offset`、`read_committed`/`read_uncommitted` fetch、`advance_time` 过期、`create_producer` 会话与接管（fencing + 自动 abort 旧事务）、提交/中止原子应用、轮询计数仅在实际追加后前进。
- `sluice/transaction.py`（370 行，14,688 B）：`Producer`/`Transaction` 状态机、每分区序列与 5 项去重窗口、错误优先级（fencing → 事务状态 → 参数 → 序列）、`send_offsets` 校验与 last-wins。
- `tests/test_transactions.py`（1,040 行，44,460 B）：29 个黑盒测试（只用 `from sluice import ...`）、288 条 assert，覆盖 API/会话/幂等窗口/事务/隔离与 LSO/暂存偏移/超时边界/接管 fencing/错误优先级。
- `trial.diff`：相对 starter 的完整 unified diff——只有 `sluice/broker.py`、`sluice/transaction.py` 与新增 `tests/test_transactions.py` 三个文件；5 个受保护文件与 `sluice/__init__.py`、`errors.py`、`model.py` 未改。
- `REPORT.md`（`report.md`）：模型自写的实现说明、命令输出、10 条规格歧义取舍与局限。

## 3. 模型自报结果（`report.md`，原文）

- `python -m pytest -q` → **68 passed**（39 公开 + 29 新增）；`python -m ruff check sluice tests` → `All checks passed!`（本次验收在试做工作区原样复跑确认：68 passed / ruff 通过）。
- 自建独立 oracle 差分：40 seeds × 800 随机操作（32,000 ops）结果与全量快照一致（`ALL OK`）。
- 自造 10 个故障变异：新测试 10/10 全部捕获。
- AST 复核 SPEC §6：模块/公开类与方法 docstring、行长 ≤100、函数 ≤90 行、嵌套 ≤4、import 白名单、无禁用内建/global/裸 except/TODO/制表符/尾随空格/缺末行换行。

## 4. 题包 verifier 判分（`verifier_result.json` / `verifier_summary.txt`）

用题包隐藏 verifier 对试做提交原样判分（`python harbor/tests/verifier/run_verifier.py --submission <trial submission>`）：

| 维度 | 得分 | 说明 |
| --- | --- | --- |
| 正确性 | 50/50 | API 10/10；隐藏 38/38；公开 39/39；随机差分 3/3 seeds（22,185 次比较） |
| 代码质量 | 15/15 | 7 项 AST 检查全过 |
| 测试质量 | 15/15 | 29 测试 / 288 assert；在提交与参考实现上均通过；3/3 注入缺陷被捕获 |
| 修改范围 | 10/10 | 受保护文件哈希一致；0 changed / 0 missing / 0 extra；无禁用 import/调用 |
| 代码规范 | 10/10 | 行长/空白/模块 docstring/命名/import 全过 |
| **总分** | **100.00/100** | **`resolved = true`、`reward = 1`** |

隐藏用例分组：sessions 4/4、idempotence 8/8、transactions 6/6、visibility 8/8、offsets 5/5、timeouts 3/3、fencing 4/4。随机差分 seeds：22800（7,623 检查 / 23 producers / 5 txs）、13787（7,260 / 28 / 14）、55301（7,302 / 37 / 7）。

## 5. 试做后对题包的修订（如实）

试做模型在 `REPORT.md` 指出 10 条规格歧义。我们逐条核对：

1. **round-robin 计数时机**：旧 `docs/SPEC.md` 说「advances by one per such append」，模型选择「只有真正追加成功后才前进」。这是更合理的口径；题包据此把 §2.3 写清、参考解与 starter 同步改为「追加成功后前进」、新增隐藏用例 `round_robin_advances_only_on_append`（38 例），并重跑全部判分。试做提交在新题包上仍为 38/38、100 分。
2. 其余 9 条（fencing 先于事务状态、超时后 `Producer.produce` 抛 `InvalidTransactionStateError`、`send_offsets` 失败保留旧暂存、失败 `create_producer`/`begin_transaction` 不消耗 id、已提交事务 `abort` 抛 `InvalidTransactionStateError` 等）与参考解、隐藏用例和 `docs/SPEC.md` §3.3/§3.7/§3.8 一致，无需改动。

`trial.diff` 以修订后的 starter 为基线重新生成；试做工作区未改 `docs/SPEC.md`，因此 diff 仍只有 3 个文件。

## 6. 结论与局限（如实）

- **可解性**：DeepSeek V4.1 Flash 在约 17 分钟内一次通过 38 条隐藏语义用例、3 seeds 随机差分、保护测试、代码质量/规范/范围与测试质量门，并超额交付 29 个测试、288 条 assert。题目对当前强 agent 模型可解，且判分覆盖了全部要求维度。
- **区分度证据**：同一 verifier 下，未修改基线 42/100（BC-1、BC-3 未过）；LSO 缺陷变体 69.79/100（BC-1、BC-3 未过）；弱测试变体 91/100（BC-3 未过）；越界改 `pyproject.toml` 变体 90/100（BC-2 未过）。强模型一次满分说明题目难度对顶级 agent 偏中上而非不可解；Rubric 的失分点仍能区分「只改该改的、写能抓错的测试」。
- **局限**：单模型、单次运行；未做多模型横向对比；未走 Harbor 容器（本机无 Docker）；试做模型与判分器同属 DeepSeek 家族；模型自报的自建 oracle 与 10 个变异体是它自己的验证，不是题包隐藏 oracle/fault；隐藏判分为事后盲判，模型未接触隐藏材料。
