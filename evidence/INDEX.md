# evidence/ — 索引与复跑说明

本目录是 SluiceMQ（ClawHunt #22800）题包的全部实跑证据。环境：Windows 11 x64 / Python 3.14.0 / pytest 9.2.0 / ruff 0.17.6（本机无 Docker；容器未实跑，见 `SOURCES_AND_LICENSES.md` §6）。所有输出均由 `scripts/run_local_check.py` 或题包 verifier 生成，可一键复跑：

```bash
python scripts/run_local_check.py        # 参考解/基线/缺陷/差分/identify/包级验收/SHA256SUMS
```

## 主判分

| 文件 | 内容 | 关键值 |
| --- | --- | --- |
| `verifier_reference.json` / `.txt` | 隐藏 verifier 对参考解 | **100.00/100，resolved=true，reward=1**；API 10/10、隐藏 38/38、公开 39、差分 3/3 seeds（22,185 检查）、测试 26/138/3-3、范围 10、质量 15、规范 10 |
| `verifier_baseline.json` / `.txt` | 隐藏 verifier 对未修改基线 | **42.00/100，resolved=false**；BC-1（API 4/10、隐藏 0/38、差分 0/3）与 BC-3（无新测试）失败 |
| `reward_reference/reward.txt`、`rubric.json` | 参考解判分落盘 | `1` |
| `reward_baseline/reward.txt`、`rubric.json` | 基线判分落盘 | `0` |

## 反例与闸门校准

| 文件 | 场景 | 结果 |
| --- | --- | --- |
| `verifier_scope_violation.json` | 参考解 + 在 `pyproject.toml` 追加 2 行注释 | 90.00，resolved=false，仅 BC-2 失败（`scope.changed=["pyproject.toml"]`） |
| `verifier_weak_tests.json` | 参考解 + 15 个占位测试（`assert True`） | 91.00，resolved=false，仅 BC-3 失败（0/3 缺陷捕获、测试质量 6/15） |
| `verifier_fault_lso.json` | 参考解 + `fault_lso_not_blocking`（LSO 恒等 HW） | 69.79，resolved=false，BC-1（隐藏 10/38 失败）与 BC-3 失败 |
| `verifier_missing_docstring.json` | 参考解删 `Transaction.commit` docstring | 97.00，resolved=false，仅 BC-4 失败（`api_docs`） |

对应 `reward_*/` 子目录保存 `reward.txt` 与完整 `rubric.json`。

## 测试与变异

| 文件 | 内容 |
| --- | --- |
| `tests.txt` | 参考解工作区：`tests/test_public.py` 39 passed、`tests/test_transactions.py` 26 passed、合计 65 passed、`ruff check` All checks passed |
| `mutants.txt` | 参考回归测试对 3 个注入缺陷：`caught=YES` ×3（aborted_visible 8 failed、lso_not_blocking 8 failed、abort_applies_offsets 3 failed） |
| `package_tests.txt` | 包级验收（`python -m pytest -q`）：四部分/Manifest/Rubric/证据/试做/授权/反例核对 |

## 强模型试做（`model_trial/`）

| 文件 | 内容 |
| --- | --- |
| `README.md` | 试做设置、产物、自报、判分、试做后修订、结论与局限 |
| `prompt.md` | 下发给试做模型的题面（与 `TASK.md`/`harbor/instruction.md` 逐字节一致） |
| `report.md` | 试做模型自写报告（原文）：实现说明、命令输出、10 条歧义取舍、局限 |
| `provenance.txt` | 可核验锚点：模型/时间线/隔离/哈希/修订披露/诚实声明 |
| `model_meta.json` | 机器可读的试做元数据与分数 |
| `verifier_result.json` / `verifier_summary.txt` / `reward/` | 题包 verifier 对试做提交的判分：**100.00/100，resolved=true，reward=1**；隐藏 38/38、差分 3/3（22,185 检查）、测试 29/288/3-3、范围 10（0 changed/extra）、质量 15、规范 10 |
| `submission/trial.diff` | 相对最终 starter 的 diff：仅 `sluice/broker.py`、`sluice/transaction.py`、`tests/test_transactions.py` 三个文件 |
| `submission/sluice/*`、`submission/tests/test_transactions.py` | 试做提交原样文件（`MANIFEST.sha256` 锁定） |

## 指纹与清单

| 文件 | 内容 |
| --- | --- |
| `identify.txt` | 内容指纹（整体 + 题面/starter/verifier/参考解/文档分组） |
| `identify_check.txt` | 跨交付去重：35 个既有交付、4,000+ 文件；identical matches 2（`.gitignore`、`pytest.ini` 两处 boilerplate），**substantive: 0** |
| `MANIFEST.sha256` | 本目录除自身与 `package_tests.txt` 外所有文件的 SHA-256（`package_tests.txt` 由验收运行之后生成，由仓库根 `SHA256SUMS` 覆盖） |

## 复跑记录（本次交付）

- `python -m pytest -q`（包级验收）→ 见 `package_tests.txt`（末行 `N passed`）。
- `python scripts/run_local_check.py` → 参考解 100.00 / 基线 42.00 / 3 faults 3/3 / identify 0 substantive / 包级验收 / `SHA256SUMS`。
- 反例场景由 `python harbor/tests/verifier/run_verifier.py --submission <control>` 生成；控制工作区在 `clawhunt-mcp/tmp/22800/` 下临时构建，交付时不随包携带。
