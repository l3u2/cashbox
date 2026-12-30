# 策略可验证性规范（Strategy Validation Protocol）

目标：让每一个选股策略都能被公平、可复现、无前视地验证，最终用同一把尺子选出最优策略。

## 1. 两条验证线，分开看

| 验证线 | 用途 | 可信度 |
|---|---|---|
| 历史回测（walk-forward） | 快速淘汰明显无效的策略、调参 | 低-中：容易过拟合、存在幸存者偏差 |
| 前瞻纸面跟踪（paper trading） | 最终决策依据 | 高：信号记录后结果未知，完全样本外 |

**规则：历史回测只用来筛候选策略，最终“买什么”只看前瞻跟踪的成绩。**

## 2. 信号记录必须满足的 6 条铁律

1. **先记录、后看结果**：策略在 T 日收盘后（或 T+1 开盘前）生成的信号，必须在结果发生前写入账本。
2. **不可篡改**：`strategy_tracker.py record` 对同一策略同一日期拒绝覆盖不同内容；想改规则就升版本号（`--strategy-version v2`），新旧版本分开统计。
3. **固定执行规则**：统一为“信号次日开盘价买入”，所有策略一致。不用收盘价、不用盘中价，避免偷价。
4. **固定观察窗口**：统一记录 1/3/5/7/10 个交易日收盘卖出的收益（入场日算第 1 天）。
5. **固定基准**：中证1000（小盘主基准）+ 沪深300（大盘对照）。超额收益 = 策略组合收益 − 基准同日同区间收益。
6. **记录成本**：估算策略时可用 `--cost-bps` 扣除双边交易成本（如 15bp），对比时保持一致。

## 3. 一个策略的成绩单（核心指标）

每个持有期分别统计：

- 平均收益、收益中位数
- 个股胜率（上涨股票占比）
- 平均超额收益（相对中证1000/沪深300）
- 跑赢基准的信号比例
- 最大回撤均值（持有期内平均最大浮亏）
- 超额收益的 t 统计量（样本够时看是否显著）
- 待结算信号数（避免只挑已完成的看）

## 4. 什么时候可以下结论

- **样本数 < 20 条信号**：只能观察，不能下结论（单日 5 只股票噪声极大）。
- **样本 ≥ 20~30 条信号**：看平均超额、跑赢基准比例是否稳定为正。
- **样本 ≥ 60 条**：再看 t 统计量（|t| > 2 才初步显著）和不同持有期的一致性。
- **横向比较原则**：所有策略用同一时间段、同一基准、同一持有期对比；同时评估很多策略时，偶然出现一个“好策略”的概率会上升，至少要求它在两个不同时间段（如前 20 条 vs 后 20 条）都为正超额。
- **持有期选择**：不要挑最好看的那个持有期来宣布成功。应在策略登记时就固定主持有期（例如 7 日），其他 1/3/5/10 日只作辅助参考。

## 5. 每日操作流程

```powershell
# 1) 策略生成信号后，立刻固化当天结果（示例为 2026-12-29 的主力资金流策略）
.\\.venv\\Scripts\\python.exe scripts\\strategy_tracker.py record `
  --strategy-id main_inflow_quant --strategy-version v1 `
  --signal-date 2026-12-29 --data-cutoff 2026-12-28 `
  --picks-file data/research/sustained_inflow_top5.csv --top 5 `
  --params "source=tencent_main;rank=score;days=7;min_days=5"

# 2) 每个交易日收盘后（15:00 后）结算到期窗口
.\\.venv\\Scripts\\python.exe scripts\\strategy_tracker.py settle

# 3) 随时查看所有策略的成绩单对比
.\\.venv\\Scripts\\python.exe scripts\\strategy_tracker.py report
```

新策略接入只需要：策略脚本输出一个包含 `code,name,quant_score` 列的 CSV（已按优劣排序），用不同的 `--strategy-id` 调用 `record` 即可。不需要改追踪工具。

## 6. 数据与目录

```
data/strategies/
  signals/<strategy_id>/<signal_date>.json   # 不可篡改的信号快照（含参数、规则、标的、分数）
  outcomes.jsonl                              # 各信号各持有期的结算结果
  prices/<code>.csv                           # 新浪日线缓存（开高低收）
```

## 7. 策略池

| strategy_id | 类型 | 规则来源 |
|---|---|---|
| `main_inflow_quant` | 主力资金流 | 腾讯财经主力净流入 + 多因子评分 |
| `momentum_60d` | 动量 | 60 日动量跳过最近 5 日 |
| `reversal_5d` | 短期反转 | 5 日跌幅 + 长期趋势过滤 |
| `low_vol_60d` | 低波动 | 20 日波动率最低 + MA60 过滤 |
| `volume_breakout_20d` | 量价突破 | 20 日新高 + 放量 |
| `ma_trend_20d` | 均线趋势 | 多头排列 + 温和涨幅 |
| `cashbox_combo_v1` | ETF 择时/轮动 | 现有组合回测（暂未接入 tracker） |

新策略统一通过 `strategy_tracker.py record` 登记，使用相同入场、持有期和基准规则。

## 8. 当前已登记信号

- `main_inflow_quant` v1，2026-12-29 信号（数据截止 2026-12-28），2026-12-30 开盘入场跟踪
  - 003006.SZ 百亚股份 (88.7)
  - 600810.SH 神马股份 (85.0)
  - 688607.SH 康众科技 (82.2)
  - 000036.SZ 华联控股 (81.4)
  - 000650.SZ 仁和药业 (76.0)

## 9. 常见坑

- 用未来数据回填历史信号（前视偏差）。
- 信号生成后因为“不看好”手动剔除标的（主观干预）。
- 只统计涨得好的信号/只挑赚钱的持有期（选择性报告）。
- 策略规则和参数事后修改却不升版本。
- 用单一信号的成功/失败下结论（至少 20-30 条）。

## 10. 每日自动定时任务

已注册 Windows 计划任务 `CashboxStrategyTracker`：

- 触发时间：每周一至周五 **15:30**（北京时间）
- 执行内容：`scripts\run_strategy_tracker.cmd` -> `strategy_tracker.py daily`
  - 结算所有信号已到期的 1/3/5/7/10 日窗口
  - 输出所有策略成绩单
- 日志：`data/strategies/logs/daily.log`（追加写入）
- 非交易日会自动跳过（无新行情时保持待结算，不会产生错误数据）

常用管理命令：

```powershell
# 查看任务
schtasks /Query /TN "CashboxStrategyTracker" /V /FO LIST

# 立即手动运行一次
schtasks /Run /TN "CashboxStrategyTracker"

# 暂停 / 恢复
schtasks /Change /TN "CashboxStrategyTracker" /DISABLE
schtasks /Change /TN "CashboxStrategyTracker" /ENABLE

# 删除
schtasks /Delete /TN "CashboxStrategyTracker" /F
```

注意：
- 该任务以当前登录用户交互方式运行，需保持该用户已登录；如需退出登录也运行，可改为 SYSTEM 账户注册（需确认代理与文件权限）。
- 自动任务只做**结算 + 成绩单**；策略信号仍由策略脚本生成并显式 `record`（避免未经确认的信号被自动登记）。
- 如需确认每日任务是否成功，检查 `data/strategies/logs/daily.log` 最新时间戳；或运行 `strategy_tracker.py report`。
