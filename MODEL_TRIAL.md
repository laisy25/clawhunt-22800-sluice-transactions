# MODEL TRIAL — 强模型试做结果（摘要）

> 完整记录、提示原文、模型报告、提交代码/diff、判分 JSON 见 `evidence/model_trial/`。

| 项 | 值 |
| --- | --- |
| 模型 | DeepSeek V4.1 Flash（`deepseek-v4.1-flash-agent`，带文件/终端工具的 agent 模式，DeepSeek Harness 子代理） |
| 时间 / 预算 | 2026-12-22 15:52–16:09（约 17 分钟；预算 35 分钟） |
| 隔离 | 独立工作区只有 starter、题面与 `docs/SPEC.md`；无参考解、隐藏用例、oracle、fault 或 verifier；要求只在工作区内读写 |
| 产物 | 重写 `sluice/broker.py`（609 行）+ `sluice/transaction.py`（370 行）；新增 `tests/test_transactions.py`（29 项 / 288 条 assert / 1,040 行）；`REPORT.md`。受保护文件未改，`trial.diff` 只有 3 个文件 |
| 模型自报（原文见 `report.md`） | `python -m pytest -q` → **68 passed**（39 公开 + 29 新增）；`ruff check` 通过；自写差分 oracle 40 seeds × 800 ops（32,000 ops）全一致；自造 10 个注入缺陷被新测试 10/10 捕获；AST 复核 SPEC §6 无问题 |
| 题包 verifier 判分 | **100.00/100，`resolved=true`，`reward=1`**：API 10/10；隐藏 38/38（sessions 4/4、idempotence 8/8、transactions 6/6、visibility 8/8、offsets 5/5、timeouts 3/3、fencing 4/4）；公开 39；随机差分 3 seeds / 22,185 检查全过；测试质量 15/15（29 测试 / 288 assert / 3 缺陷全捕获）；修改范围 10/10（0 changed / 0 extra）；代码质量 15/15；代码规范 10/10 |

**如实记录**：试做模型一次通过全部隐藏功能、差分不变量、测试质量与范围闸门，并超额写了 29 个测试（要求 ≥6 个 / ≥15 assert）。它在报告中主动列了 10 条规格歧义及取舍；其中「round-robin 计数器只在实际追加后前进」一条与题包最终口径一致，我们据此把 `docs/SPEC.md` §2.3 写清并新增隐藏用例
`round_robin_advances_only_on_append`，试做提交复评仍 38/38。其余 9 条（fencing 与 abort 的优先级、超时后 `Producer.produce` 抛 `InvalidTransactionStateError`、`send_offsets` 失败保留旧暂存、失败调用不消耗 id 等）与参考解行为一致，已在 `docs/SPEC.md` §3.3/§3.7/§3.8 有明确依据。

**结论**：题面对当前主流强模型**可解**且可被完整判分；基线 42/100、注入缺陷变体 69.79/100、弱测试变体 91/100（BC-3 未过）、越界改文件变体 90/100（BC-2 未过），说明 Rubric 与 Blocking 不是摆设。难度主要体现在：38 条隐藏语义用例（LSO 队头阻塞、abort 跳过与 `next_offset`、超时边界、epoch fencing 与事务状态机优先级）、3 seeds × 260 步随机差分、以及「新测试必须在参考实现上通过且能抓 ≥2/3 注入缺陷」的黑盒测试质量门。

**局限**：单模型、单次运行；网关其它强模型（GPT/Claude 等）未可用，未做横向对比；试做未走 Harbor 容器（在隔离目录用同一 starter/题面完成，由同一 verifier 判分）；试做模型与判分器同属 DeepSeek 家族；隐藏判分是事后进行，模型未见过隐藏用例、oracle 与 3 个 fault；模型自报的自建差分 oracle 与自造 10 个变异体是模型自己的验证手段，不代表题包隐藏 oracle/fault。
