# 跨交易所价格领先性套利（Lead-Lag Arbitrage）详细设计方案

> 作者：`@agy` ｜ 审阅与实现协作：`@claude` ｜ 目标分支：`feat/lead-lag-arb`（工作区 `/home/jackwu321/dex-arb-dev`）

---

## 1. 背景、目标与设计原则

### 1.1 实盘数据观察（基于 `/home/jackwu321/dex-arb/xyz_shadow_logs` 只读样本）

对现有 `xyz` / `io`（Hyperliquid builder dex）与 `LIGHTER` 的高频 BBO 与分钟级录制数据进行检查，可以观察到清晰的跨交易所微观结构特征：

1. **显著且随标的不同的流动性/报价延迟差异**：
   - 例如 `bbo-NVDA.csv` 中，`XYZ` 盘口价差约 `0.01`（~0.65 bps）、L1 挂单量常在 `50–450 NVDA`，而 `LIGHTER` 价差约 `0.015–0.025`（~1.0–1.6 bps）、L1 挂单量约 `1–65 NVDA`，且 `LIGHTER` 吃单费率为 `0.0 bps`（`XYZ` 为 `0.9 bps`）。当 `XYZ` 出现急跌（例如 `t=1796183791→1796183792`，`153.85 → 153.79`，-6 bps），`LIGHTER` 在同一时刻几乎未动（`153.954/153.962`），约 1 秒后才补跌至 `153.887/153.913`。
   - 相反，对于部分 `io` 标的或不同市场阶段，也可能是 `LIGHTER` 流动性更好、`ENTROPY` 滞后。因此策略**绝不能写死哪一边是领先端**，必须支持双向可配置及在线实证识别。
2. **持续存在的结构性基差（Structural Basis）**：
   - 两个交易所之间因资金费率、指数口径差异存在缓慢漂移的基差（例如 `NVDA` 的 `premium_mean_bps` 稳定在 `-8 ~ -9 bps`）。
   - Lead-Lag 信号必须基于**剥离结构性基差后的瞬时偏离（Residual Dislocation）**，而不是直接比较两个交易所的绝对价格差。

### 1.2 核心设计原则

1. **模块化共存，零破坏原有双腿对冲模式**：
   - 新增独立配置段 `lead_lag`（默认 `enabled: false`）与独立模块目录 `src/lead_lag/`。
   - 当 `lead_lag.enabled == false` 时，原有双腿对冲套利的 24 门扫描、双腿执行、no-loss lot book、对冲循环、CSV 格式、日志文本保持 100% 不变；现有 `single_leg` 配置段保持原样不复用，确保历史测试行为不被破坏。
2. **最大化复用原项目成熟基础设施**：
   - 复用单线程 `tokio` (`current_thread` + `LocalSet`) + `Rc<Engine>` + `RefCell`（**严格禁止跨 `.await` 持有 `RefCell` 借用**）与可注入时钟 `crate::clock::{now, mono}`。
   - 复用 `feeds/hl.rs`、`feeds/lighter.rs` 实时 L2/BBO WebSocket、`OrderBook::{is_fresh, data_fresh, walk_depth, sorted_asks, sorted_bids}`、`Venue::px_round` / `send_taker`。
   - 复用 `hard_limits.yaml`、`weights.yaml`、`Ledger`（`margin_claims.json`）、`risk.rs`（`risk_gate_leg` 强平距离与储备金校验）、`riskloop.rs`（`balance_loop`、`auto_topup`）、`reconcile.rs`（断流检测 `venue_down` 与 Lighter 90s 延迟确认机制）。
   - 复用 `--shadow` 的 `ShadowVenue` 与 `PathPlan::assert_shadow_safe`（P0 隔离红线：无密钥、不写交易所、只写 `--log-dir`）。
3. **实证先行、成本完备、风控优先**：
   - 每一笔入场必须经过「实证领先性验证 → 方向性脉冲确认 → 残余偏离确认 → 扣除真实 L2 深度滑点与双边费率后的净期望收益 > 门槛 → 风控门控」全链路校验。
   - 单边方向性持仓自带「领先端反转提早止损 + 偏离消失退出 + 硬价格止损 + 收敛/移动止盈 + 时间止损 + 断流应急平仓 + 日内亏损熔断」。

---

## 2. 价格领先性识别与实证统计度量（`src/lead_lag/estimator.rs`）

### 2.1 高频盘口采样与参考价选择

每次任一交易所盘口更新（由 `Engine::notify_fn` 同步触发 `ll_on_book_update(venue, now)`）时，若该交易所盘口非空且 `best_bid < best_ask`，记录样本 `(ts, bid, bid_sz, ask, ask_sz, mid, micro, spread_bps)`：

- **中价（Midprice）**：$P_{\text{mid}} = \frac{b + a}{2}$
- **微价（Microprice，L1 挂单量加权）**：
  $$P_{\text{micro}} = \begin{cases} \dfrac{b \cdot q_a + a \cdot q_b}{q_b + q_a}, & q_b + q_a > 0 \\ P_{\text{mid}}, & \text{otherwise} \end{cases}$$
  微价能在买一/卖一被吃薄但档位尚未跳动前提前反映方向压力。配置 `price_source: "mid" | "micro"`（默认 `"mid"`，可选 `"micro"`）。
- 每个交易所维护一个有界环形缓冲 `VecDeque<BookSample>`（覆盖 `max(stats_window_sec, basis_window_sec) + 10s`，并设最大条数上限如 `20_000` 防内存无限增长）。

### 2.2 慢速结构性基差剥离（Structural Basis $B_t$）

定义 `Entropy` 相对 `Hedge` 的瞬时基差（与原项目 `premium_bps` 方向一致）：
$$\text{prem\_bps}(t) = \left(\frac{P_E(t)}{P_H(t)} - 1\right) \times 10^4$$

- 以固定 1 秒步长采样（不在每次高频跳动时重复压入，避免脉冲期间权重过高），维护最近 `basis_window_sec`（默认 `600s`）内的基差序列。
- 结构性基差 $B_t = \text{median}(\text{basis\_hist})$（启动时可从 `PathPlan::midline_seed_csv` 的 `premium_mean_bps` 预热，避免冷启动等待）。
- 给定当前领先端 `leader` 与跟随端 `follower`，定义以领先端为分子的瞬时基差与结构基差：
  - 若 `leader == Entropy`：$\text{basis\_lf}(t) = \left(\frac{P_E(t)}{P_H(t)} - 1\right)\times 10^4$，$B_{\text{lf}} = B_t$；
  - 若 `leader == Hedge`：$\text{basis\_lf}(t) = \left(\frac{P_H(t)}{P_E(t)} - 1\right)\times 10^4$，$B_{\text{lf}} = \left(\frac{1}{1 + B_t / 10^4} - 1\right)\times 10^4$（精确转换，大基差下无近似误差）。
- 方向 $d \in \{+1\text{ (做多跟随端)}, -1\text{ (做空跟随端)}\}$ 下的**残余偏离（Residual Dislocation）**：
  $$\text{disloc\_bps}(t, d) = d \cdot \left(\text{basis\_lf}(t) - B_{\text{lf}}\right)$$
  当领先端上涨而跟随端未动时，$\text{basis\_lf}(t) > B_{\text{lf}}$，$d=+1$ 下 $\text{disloc\_bps} > 0$；领先端下跌而跟随端未动时，$\text{basis\_lf}(t) < B_{\text{lf}}$，$d=-1$ 下 $\text{disloc\_bps} > 0$。

### 2.3 在线领先性实证度量（双指标交叉验证）

#### 指标 A：多滞后收益率互相关与领先-滞后比（CCF & LLR）

将两所价格流重采样到统一离散时间网格 $\Delta t = \text{grid\_ms}$（默认 `250ms`，使用前向填充 last-value-carried-forward，单次重采样仅在统计刷新周期 `stats_refresh_sec` 如 `5s` 运行，开销极低）：

$$r_E(k) = \left(\frac{P_E(t_k)}{P_E(t_{k-1})} - 1\right)\times 10^4, \qquad r_H(k) = \left(\frac{P_H(t_k)}{P_H(t_{k-1})} - 1\right)\times 10^4$$

在滞后阶数 $\ell \in \{1, 2, \dots, L_{\max}\}$（默认 $L_{\max} = \lceil \text{max\_lag\_sec} / \Delta t \rceil$，如 `3.0s / 0.25s = 12` 阶）上计算皮尔逊相关系数（分母方差 `< 1e-12` 时返回 `0.0`）：

$$\rho_{E \to H}(\ell) = \text{Corr}\big(r_E(k - \ell),\; r_H(k)\big), \qquad \rho_{H \to E}(\ell) = \text{Corr}\big(r_H(k - \ell),\; r_E(k)\big)$$

导出核心领先性统计量：
- 方向累积正相关强度：
  $$S_{E \to H} = \sum_{\ell=1}^{L_{\max}} \max\big(0,\, \rho_{E \to H}(\ell)\big), \qquad S_{H \to E} = \sum_{\ell=1}^{L_{\max}} \max\big(0,\, \rho_{H \to E}(\ell)\big)$$
- **领先-滞后比（Lead-Lag Ratio, LLR）**：
  $$\text{LLR}_{E \to H} = \frac{S_{E \to H} + \varepsilon}{S_{H \to E} + \varepsilon}, \qquad \varepsilon = 0.05$$
  （加入平滑项 $\varepsilon$ 避免噪音接近 0 时比值爆炸；同理 $\text{LLR}_{H \to E} = 1 / \text{LLR}_{E \to H}$。）
- **峰值滞后与峰值相关性**：
  $$\ell^* = \arg\max_{1 \le \ell \le L_{\max}} \rho_{\text{lead}\to\text{follow}}(\ell), \qquad \rho^* = \rho_{\text{lead}\to\text{follow}}(\ell^*), \qquad \hat{\tau}_{\text{ccf}} = \ell^* \cdot \Delta t$$
- **领先端滚动波动率**：$\hat{\sigma}_{\text{lead}}(W_{\text{imp}}) = \text{std}(r_{\text{lead}}) \cdot \sqrt{W_{\text{imp}} / \Delta t}$（用于 Z-score 标准化与异常波动过滤）。

#### 指标 B：历史脉冲条件跟随实证（Empirical Follow-Through Tracker）

互相关可能被小幅震荡主导，因此额外维护一个**脉冲事件实证追踪器**（环形缓冲最近 `empirical_max_events`，默认 `100` 个事件，带冷却去重避免同一波行情重复记数）：

- 每当候选领先端在 $W_{\text{imp}}$ 内产生显著移动 $|\Delta_{\text{lead}}| \ge \theta_{\text{probe\_bps}}$ 且存在残余偏离时，登记一条待评估探针 `(t0, dir, lead_move_bps, disloc_bps, follow_mid_0, follow_entry_cost_bps)`。
- 在观察窗口 `empirical_horizon_sec`（默认 `5.0s`）内跟踪跟随端价格轨迹，窗口到期后结算：
  - **跟随捕获比例**：$\beta_i = \text{clamp}\!\left(\dfrac{d \cdot (P_F(t_0 + H)/P_F(t_0) - 1)\times 10^4}{\max(\text{disloc\_bps}_i, 1.0)},\; -0.5,\; 1.5\right)$
  - **是否覆盖成本命中**：$\text{hit}_i = \mathbb{I}\big(d \cdot (P_F^{\text{best}}(t_0..t_0+H)/P_F(t_0) - 1)\times 10^4 > \text{cost\_bps}_i\big)$
  - **半程追赶延迟** $\tau_i$：跟随端首次捕获 $\ge 50\%$ 偏离的耗时（秒）。
- 汇总实证指标：
  - $\hat{\beta}$：最近事件 $\beta_i$ 的截尾均值 / 中位数，受 `[0.0, beta_cap]` 钳制；样本不足 `min_impulse_samples`（默认 `10`）时采用与保守先验 `prior_beta`（默认 `0.65`）的线性收缩权重 $\frac{n}{N_{\min}}\hat{\beta}_{\text{emp}} + \left(1 - \frac{n}{N_{\min}}\right)\beta_{\text{prior}}$。
  - $p_{\text{hit}}$：最近事件的命中率。
  - $\hat{\tau}_{\text{lag}}$：命中事件的中位追赶延迟。

### 2.4 领先交易所判定模式（`leader_mode`）

| 模式 | 判定规则 | 说明 |
|---|---|---|
| `entropy` | 固定 `leader = Entropy`，`follower = Hedge` | 适用于先验明确的组合（如 `XYZ -> LIGHTER`） |
| `hedge` | 固定 `leader = Hedge`，`follower = Entropy` | 适用于 `LIGHTER -> ENTROPY(io)` |
| `auto` | 当有效网格样本数 $\ge \text{min\_grid\_samples}$：若 $\text{LLR}_{E\to H} \ge \text{min\_llr}$ 且 $\rho^*_{E\to H} \ge \text{min\_lead\_corr}$ 选 `Entropy`；若 $\text{LLR}_{H\to E} \ge \text{min\_llr}$ 且 $\rho^*_{H\to E} \ge \text{min\_lead\_corr}$ 选 `Hedge`；否则 `None`（暂停开仓）。切换须满足滞回带（`switch_margin = 0.25`）且当前无持仓。 | 防止在无明显领先关系或角色互换的标的上盲目交易 |

**实证门槛开关（`require_empirical_edge: bool`，默认 `true`）**：
- 开启时，即便是固定 `entropy`/`hedge` 模式，也要求：
  1. 统计窗口已预热（网格样本数 $\ge \text{min\_grid\_samples}$，基差样本 $\ge \text{min\_basis\_samples}$）；
  2. $\rho^*_{\text{lead}\to\text{follow}} \ge \text{min\_lead\_corr}$（默认 `0.15`）且 $\text{LLR} \ge \text{min\_llr}$（默认 `1.3`）；
  3. 当脉冲样本数 $\ge \text{min\_impulse\_samples}$ 后，要求 $\hat{\beta} \ge \text{min\_follow\_beta}$（默认 `0.35`）且 $p_{\text{hit}} \ge \text{min\_hit\_rate}$（默认 `0.50`）。
- 关闭时（`false`，适合单元测试与冷启动探索），仍计算并打印上述统计量，仅不阻断开仓（$\hat{\beta}$ 使用 `prior_beta`）。

---

## 3. 方向性信号、费率与真实深度滑点模型（`src/lead_lag/cost.rs`, `signal.rs`）

### 3.1 入场信号触发条件（全部满足才生成开仓计划）

对当前确定的 `(leader, follower)` 与方向 $d \in \{+1, -1\}$：

1. **领先端明确方向脉冲**：
   - 在回看窗口 $W_{\text{imp}}$（`impulse_window_sec`，默认 `1.0s`）内：
     $$\Delta_{\text{lead}} = d \cdot \left(\frac{P_{\text{lead}}(t)}{P_{\text{lead}}(t - W_{\text{imp}})} - 1\right)\times 10^4 \ge \text{min\_impulse\_bps}$$
   - **波动率 Z-score 门控**（`min_impulse_zscore > 0` 时启用，默认 `1.5`）：
     $$z_{\text{lead}} = \frac{\Delta_{\text{lead}}}{\max(\hat{\sigma}_{\text{lead}}(W_{\text{imp}}),\, \text{vol\_floor\_bps})} \ge \text{min\_impulse\_zscore}$$
   - **防假尖刺 / 持续性确认**：
     - 信号首次满足后进入 `armed` 状态，需持续满足至少 `signal_persist_sec`（默认 `0.10s`，可通过 `schedule_poke` 精准唤醒）；
     - 且从脉冲窗口内极值点 $P_{\text{lead}}^{\text{ext}}$ 回撤不超过 `max_leader_retrace_frac * Δ_lead`（默认 `0.30`），防止领先端单笔扫单后已立刻反弹。
2. **跟随端尚未完成追赶**：
   - 残余偏离 $\text{disloc\_bps}(t, d) \ge \text{min\_disloc\_bps}$（默认 `4.0 bps`）；
   - 跟随端在 $W_{\text{imp}}$ 内的同向涨幅满足 $\Delta_{\text{follow}} \le \text{max\_follower\_caught\_frac} \cdot \Delta_{\text{lead}}$（默认 `0.40`，即跟随端追赶进度不超过 40%）。
3. **双边盘口健康度过滤**：
   - 领先端与跟随端均通过 `is_fresh(staleness_sec)` 与 `data_fresh(data_gap_sec, data_lag_sec)`；
   - 跟随端最优买卖价差 $\text{spread}_F \le \text{max\_follower\_spread\_bps}$（默认 `15.0 bps`）；
   - 领先端最优买卖价差 $\text{spread}_L \le \text{max\_leader\_spread\_bps}$（默认 `15.0 bps`）；
   - 领先端短期波动率 $\hat{\sigma}_{\text{lead}}(W_{\text{imp}}) \le \text{max\_volatility\_bps}$（默认 `40.0 bps`，过滤极端闪崩/新闻插针）。

### 3.2 费率与真实盘口深度滑点模型（无重复计费）

> **关键设计**：直接对跟随端真实 L2 盘口同时做**入场侧深度遍历**与**出场侧深度遍历**（复用 `book::walk_depth`），从而精确计入买卖价差 + L2 真实冲击成本，**避免把半价差与深度滑点重复扣除**。

#### 费率配置支持（吃单 / 挂单）

- 在 `VenueConf` 新增可选字段 `maker_fee_bps: f64`（YAML 键 `entropy.maker_fee_bps`、`hedge.maker_fee_bps`，默认 `0.0`），并在 `Venue` trait 新增带默认实现的 `fn maker_fee_bps(&self) -> f64 { 0.0 }`（`HlVenue` / `LighterVenue` / `ShadowVenue` 覆写返回配置值，零破坏现有测试 stub）。
- 定义订单执行风格 `OrderStyle { Taker, Maker }`：
  - v1 执行层统一使用现有 `Venue::send_taker`（IOC 吃单，原子成交/撤单、无挂单残留、兼容 LIVE 与 `ShadowVenue::simulate_ioc`、无需改动 Lighter Go FFI）；
  - `CostModel` 按 `entry_style`（默认 `Taker`）与 `exit_style`（默认 `Taker`，预留 `Maker` 费率与 Phase-2 被动止盈挂单接口）分别取 `taker_fee_bps` 或 `maker_fee_bps`，并记录完整的费用拆解到交易日志与 CSV。

#### 给定目标仓位 $Q > 0$ 的精确净收益公式

设跟随端当前有序卖盘 `asks = follower.sorted_asks()`，有序买盘 `bids = follower.sorted_bids()`，并记：
- 入场费率 $f_{\text{in}} = \text{fee}_{\text{entry}} / 10^4$，出场费率 $f_{\text{out}} = \text{fee}_{\text{exit}} / 10^4$；
- 预期跟随端价格移动比例 $\hat{\mu} = \hat{\beta}_{\text{eff}} \cdot \text{disloc\_bps} / 10^4$（其中 $\hat{\beta}_{\text{eff}} = \min(\hat{\beta}, \text{beta\_cap})$）；
- 延迟与逆向选择安全缓冲 $b_{\text{buf}} = \text{latency\_slip\_buffer\_bps} / 10^4$（默认 `1.0 bps`）。

1. **做多跟随端（$d = +1$）**：
   - 入场遍历卖盘：`let (entry_marginal_px, entry_notional) = walk_depth(&asks, Q);`（要求总可用卖盘深度 $\ge Q$），入场均价 $P_{\text{in}} = \text{entry\_notional} / Q$；
   - 出场基准遍历买盘：`let (_exit_m, exit_base_notional) = walk_depth(&bids, Q);`（要求买盘深度 $\ge Q$），当前同量平仓均价 $P_{\text{out},0} = \text{exit\_base\_notional} / Q$；
   - 跟随端追赶后的预期出场均价：$P_{\text{out}}^{\text{proj}} = P_{\text{out},0} \cdot (1 + \hat{\mu})$；
   - **完整往返盘口滑点成本**（含买一卖一价差 + 双边 L2 深度冲击）：
     $$\text{book\_rt\_cost\_bps}(Q) = \left(\frac{P_{\text{in}}}{P_{\text{out},0}} - 1\right)\times 10^4$$
   - **预期净收益（USD 与 bps，乘法精确形式）**：
     $$\text{exp\_net\_usd}(Q) = Q \cdot \Big[P_{\text{out}}^{\text{proj}}(1 - f_{\text{out}}) - P_{\text{in}}(1 + f_{\text{in}}) - P_{\text{in}} \cdot b_{\text{buf}}\Big]$$
     $$\text{exp\_net\_bps}(Q) = \frac{\text{exp\_net\_usd}(Q)}{Q \cdot P_{\text{in}}} \times 10^4$$

2. **做空跟随端（$d = -1$）**：
   - 入场遍历买盘：`let (entry_marginal_px, entry_notional) = walk_depth(&bids, Q);`，$P_{\text{in}} = \text{entry\_notional} / Q$；
   - 出场基准遍历卖盘：`let (_exit_m, exit_base_notional) = walk_depth(&asks, Q);`，$P_{\text{out},0} = \text{exit\_base\_notional} / Q$；
   - 追赶后的预期平空均价：$P_{\text{out}}^{\text{proj}} = P_{\text{out},0} \cdot (1 - \hat{\mu})$；
   - **完整往返盘口滑点成本**：
     $$\text{book\_rt\_cost\_bps}(Q) = \left(\frac{P_{\text{out},0}}{P_{\text{in}}} - 1\right)\times 10^4$$
   - **预期净收益**：
     $$\text{exp\_net\_usd}(Q) = Q \cdot \Big[P_{\text{in}}(1 - f_{\text{in}}) - P_{\text{out}}^{\text{proj}}(1 + f_{\text{out}}) - P_{\text{in}} \cdot b_{\text{buf}}\Big]$$
     $$\text{exp\_net\_bps}(Q) = \frac{\text{exp\_net\_usd}(Q)}{Q \cdot P_{\text{in}}} \times 10^4$$

#### 动态深度定容与防追高 IOC 限价（`plan_lead_lag`）

1. 计算**经济盈利价格边界** $P_{\text{econ}}$（超过此价即不再满足 `min_net_edge_bps`）：
   - Long：用当前 `best_bid` 推算 $P_{\text{out},0}^{\text{top}} = b_F$，边际可承受最高买入价：
     $$P_{\text{econ}}^{\text{buy}} = \frac{b_F (1 + \hat{\mu})(1 - f_{\text{out}})}{1 + f_{\text{in}} + b_{\text{buf}} + \text{min\_net\_edge\_bps}/10^4}$$
   - Short：用当前 `best_ask` 推算 $P_{\text{out},0}^{\text{top}} = a_F$，边际可承受最低卖出价：
     $$P_{\text{econ}}^{\text{sell}} = \frac{a_F (1 - \hat{\mu})(1 + f_{\text{out}})}{1 - f_{\text{in}} - b_{\text{buf}} - \text{min\_net\_edge\_bps}/10^4}$$
2. 遍历入场侧 L2 盘口，累计价格位于 $P_{\text{econ}}$ 以内的总深度 $Q_{\text{prof}}$，结合 `take_fraction`（默认 `0.5`）与名义上限 $U_{\text{cap}}$：
   $$Q_0 = \text{floor\_step}\!\left(\min\!\Big(Q_{\text{prof}} \cdot \text{take\_fraction},\; \frac{U_{\text{cap}}}{P_{\text{top}}},\; Q_{\text{exit\_book}} \cdot \text{take\_fraction}\Big),\; \text{follower\_step}\right)$$
   其中 $U_{\text{cap}} = \min(\text{max\_order\_notional\_usd},\; \text{remaining\_pos\_headroom},\; \text{dynamic\_margin\_order\_cap})$，且 `follower_step = 10^-follower.size_decimals()`。
3. 以 $Q_0$ 代入上述精确双边 `walk_depth` 计算 `exp_net_bps(Q_0)`；若因深度递增导致 `exp_net_bps(Q_0) < min_net_edge_bps`，按步长/二分缩量至满足净收益门槛（若缩至低于 `min_base` 或 `min_notional`，返回 `PlanReject::InsufficientNetEdge` / `BelowMinNotional`）。
4. **入场 IOC 限价（防追高核心）**：
   - Long：`limit_px = follower.px_round(min(entry_marginal_px * (1 + entry_slippage_bps/1e4), P_econ_breakeven), false)`（向下取整，绝不多付）；
   - Short：`limit_px = follower.px_round(max(entry_marginal_px * (1 - entry_slippage_bps/1e4), P_econ_breakeven), true)`（向上取整，绝不少卖）；
   - 这样即使在订单飞往交易所的几十毫秒内跟随端做市商已撤单改价，IOC 单会干净 `canceled`（0 成交），**绝不在已经追平的盘口上追高接盘**。

---

## 4. 持仓生命周期、退出规则与完备风控

### 4.1 持仓数据结构与持久化（`src/lead_lag/state.rs`）

单标的同一时间默认只允许持有 **1 笔活跃方向性仓位**（`allow_pyramiding: false`，可通过硬上限与 `max_position_usd` 控制总量）：

```rust
pub struct ActivePosition {
    pub id: u64,
    pub follower: VenueId,
    pub leader: VenueId,
    pub side: i32,                  // +1 Long, -1 Short
    pub qty: f64,                   // 实际已成交跟随端基础币数量
    pub entry_px: f64,              // 实际成交 VWAP（无 avg_px 时保守取 limit_px）
    pub entry_ts: f64,              // 成交时刻（clock::now()）
    pub entry_fee_bps: f64,         // 入场费率
    pub leader_entry_mid: f64,      // 入场时领先端参考价
    pub leader_peak_mid: f64,       // 持仓期间领先端最有利价格
    pub basis_at_entry_bps: f64,    // 入场时结构性基差 B_lf
    pub expected_move_bps: f64,     // 入场时预期跟随涨幅
    pub peak_mark_net_bps: f64,     // 持仓期间出现过的最高可执行净收益（移动止盈用）
    pub exit_attempts: u32,
    pub last_exit_attempt_ts: f64,
}
```

每次开仓成交、部分平仓、全平、对账修正后，原子写入 `<log-dir>/ll-state-<SYM>.json`（`write_atomic`），重启可恢复持仓上下文（若文件缺失但链上有仓位，见 §4.4 异常处理）。

### 4.2 五级优先级退出状态机（`evaluate_exit`）

持仓期间，**任一交易所盘口更新**（领先端或跟随端）以及 **100ms 精确定时唤醒（`schedule_poke`）** 都会触发退出评估，按以下严格优先级判定：

| 优先级 | 触发原因 (`ExitReason`) | 触发条件 | 滑点档位 |
|---|---|---|---|
| **P1** | `EmergencyCircuit` / `LeaderStale` | ① 触发日内止损或手动/异常熔断；② 跟随端强平距离 `< risk.hard_distance`；③ 领先端盘口断流/过期超过 `leader_stale_exit_sec`（默认 `2.0s`）且跟随端盘口仍新鲜（**绝不在盲于领先端的情况下继续裸持方向仓**） | `stop_slippage_bps`（紧急升级） |
| **P2** | `LeaderReversal` / `DislocVanish`（**提早止损核心**） | ① **领先端反转**：$\text{lead\_pnl\_bps} = d \cdot (P_L(t)/P_L(t_0) - 1)\times 10^4 \le -\text{leader\_reversal\_stop\_bps}$（默认 `-3.0 bps`）；或从持仓期间领先端极值回撤 $\ge \text{leader\_retrace\_stop\_bps}$（默认 `5.0 bps` 且当前跟随端尚未盈利）；② **偏离消失未盈利**：持仓超过 `min_hold_sec`（默认 `0.25s`）后，当前残余偏离 $d\cdot(\text{basis\_lf}(t) - B_{\text{entry}}) \le \text{disloc\_vanish\_bps}$（默认 `0.5 bps`）且当前可执行净盈亏 `< min_tp_bps`（说明领先端已回落抹平价差，逻辑失效，立刻抢在跟随端反应前平仓） | `stop_slippage_bps` |
| **P3** | `AdverseStop`（硬价格止损） | 用当前跟随端真实 L2 盘口计算可执行净盈亏：$\text{mark\_net\_bps} = d\cdot(\text{exit\_vwap}(Q)/\text{entry\_px} - 1)\times 10^4 - f_{\text{in}} - f_{\text{out}} \le -\text{adverse\_stop\_bps}$（默认 `-8.0 bps`） | `stop_slippage_bps` |
| **P4** | `TakeProfit` / `TrailingTP`（止盈与收敛退出） | 满足其一：① $\text{mark\_net\_bps} \ge \text{target\_tp\_bps}$（动态目标 $\max(\text{min\_tp\_bps},\; \gamma \cdot \text{expected\_move\_bps})$，并受 `take_profit_bps` 上限约束）；② 基差收敛（$\text{disloc\_now} \le \text{converge\_exit\_bps}$，默认 `1.0 bps`）且 $\text{mark\_net\_bps} \ge \text{min\_tp\_bps}$；③ 若启用移动止盈（`trailing_activate_bps > 0`）：`peak_mark_net_bps >= trailing_activate_bps` 且 `peak_mark_net_bps - mark_net_bps >= trailing_drawdown_bps` | `exit_slippage_bps` |
| **P5** | `TimeoutExit`（时间止损） | `now - pos.entry_ts >= effective_max_hold_sec`（默认 `max_hold_sec = 10.0s`；若启用自适应 `adaptive_timeout_mult > 0`，取 $\text{clamp}(\text{mult}\cdot\hat{\tau}_{\text{lag}},\, \text{min\_hold\_sec}\cdot 4,\, \text{max\_hold\_sec})$） | `stop_slippage_bps` |

#### 平仓执行与重试升级机制

- **所有平仓单强制 `reduce_only = true`**，杜绝因网络重发或状态漂移反手开出反向仓位。
- **限价单递增滑点**：第 $k$ 次平仓尝试（$k \ge 0$）使用有效滑点：
  $$\text{slip}_k = \min\!\Big(\text{base\_slip} \cdot 1.5^k,\; \text{max\_exit\_slippage\_bps}\Big)$$
  其中 `base_slip` 在止盈时取 `exit_slippage_bps`（默认 `4.0`），在止损/反转/超时/紧急退出时取 `stop_slippage_bps`（默认 `15.0`），上限 `max_exit_slippage_bps`（默认 `50.0`）。
- 若出现部分成交或撤单：更新剩余 `pos.qty`，设置 `exit_attempts += 1`，`schedule_poke(exit_retry_sec)`（默认 `0.3s`）继续平仓直至 `pos.qty < follower.min_base()` 或名义值 `< min_notional`（dust 清理记账）。
- 若连续平仓失败达到 `max_exit_retries`（默认 `5`）或遭遇 `RATE_LIMITED` / `venue_down`：记录 `CRITICAL`，停止新开仓，并在退避/恢复后由 `strategy_loop` 与 `reconcile_loop` 持续尝试 `reduce_only` 直到彻底平仓。

### 4.3 完备风控矩阵

1. **仓位与硬上限控制**：
   - `lead_lag.max_position_usd`、`lead_lag.max_order_notional_usd` 均受 `hard_limits.yaml`（`symbols.<SYM>.max_position_usd`、`max_order_notional_usd`）强制钳制；未在 `hard_limits.yaml` 登记的品种自动钳制为 `0`（拒绝开仓）。
   - 动态资金模式（`sizing.dynamic: true`）开启时，继续由 `balance_loop` 刷新 `weights.yaml` 与两边账户净值，计算跟随端动态上限 `st.v[follower].cap_usd`；同时复用 `Ledger`（`margin_claims.json`）在开仓前声明保证金，防止多品种并发超用自由保证金。
2. **强平距离与保证金门控**：
   - 开仓前直接复用 `Engine::risk_gate_leg(follower, signed_qty, limit_px, now)`：校验开仓后模型强平距离 $\ge \text{risk.min\_open\_distance}$ 且可用保证金减去其他品种声明与本单需求 $\ge \text{reserve\_usd}$；
   - `balance_loop` + `risk_actions`（`auto_topup`）在持仓期间持续运行，自动在逼近 `topup_distance` 时补充逐仓保证金。
   - 任何平仓动作永远绕过开仓风控门控（降风险操作永不被拦截）。
3. **行情过期、断流与 API 故障保护**：
   - 任一交易所 `!is_fresh(staleness_sec)`、`!data_fresh(...)`、`!ready_to_trade()`、`venue_down.is_some()`、`venue_limited`、`!venue_rate_ok` 均阻止开仓；
   - 持仓时若领先端断流超 `leader_stale_exit_sec`，立刻触发 P1 应急平仓。
4. **连亏冷却与日内亏损熔断（Circuit Breakers）**：
   - 维护 UTC 自然日维度的已实现净盈亏 `daily_realized_pnl_usd`（按 UTC 日期 `floor(now / 86400)` 归零）、当前未实现盈亏 `unrealized_pnl_usd` 与连续亏损笔数 `consec_losses`：
     - **单笔连亏冷却**：`consec_losses >= max_consecutive_losses`（默认 `4`）→ 暂停开仓 `loss_cooldown_sec`（默认 `300s`），打印 `WARNING [LL-RISK]`；
     - **日内止损硬熔断**：`daily_realized_pnl_usd + unrealized_pnl_usd <= -daily_loss_stop_usd`（默认 `50.0`，且由 `hard_limits.yaml` 的 `daily_loss_stop_usd` 强制钳制上限！）→ 立刻设置 `halted = true`（不自动恢复），若当前有持仓则立即触发 P1 平仓，打印 `CRITICAL [LL-RISK] DAILY LOSS STOP`；
     - **连续执行异常熔断**：沿用 `max_consecutive_errors`（默认 `3`），连续硬错误/未确认订单直接停机告警。
5. **交易时段与异常波动保护**：
   - 复用 `no_trade_windows_et` / `no_open_windows_et`（美股开收盘窗口不新开仓，允许平仓）；
   - 开仓后强制 `post_trade_cooldown_sec`（默认 `2.0s`），亏损平仓后强制 `post_loss_cooldown_sec`（默认 `10.0s`），防止连续追单反复止损。
6. **对账与 Leader 零仓位不变量**：
   - `reconcile_loop` 保持运行（LIVE 模式）：
     - 若检测到 **Leader 交易所**链上仓位 $|pos_{\text{leader}}| > \text{net\_tol}$：打印 `CRITICAL`，禁止新开仓（策略绝不擅自操作 Leader 仓位，需人工排查）；
     - 若检测到 **Follower 交易所**链上仓位与本地 `ActivePosition` 不一致（经 Lighter 90s 延迟保护确认后）：
       - 本地有仓但链上已平 → 清除 `ActivePosition` 并持久化；
       - 本地无仓但链上有孤儿仓位（如未确认订单事后成交或重启遗留）→ 接管为 `ActivePosition`（以链上 `entry_px` 或当前中价作基准）并立即标记 `EmergencyCircuit` 执行保护性平仓（避免裸仓失控）。
   - `unresolved` 订单期间严格阻断新开仓，待 `late_settlement` 或 `reconcile` 确认后再恢复。
7. **优雅停机（`flatten_on_shutdown: true`）**：
   - 收到 SIGINT/SIGTERM 后，先等待在途执行完成，然后在关闭行情 WebSocket 之前，对仍持有的跟随端仓位发起 `reduce_only` 平仓（受 10s 超时保护）；随后再停止 feeds 并打印汇总统计（含交易数、胜率、总已实现净 PnL、费用、按退出原因分类计数）。

---

## 5. 代码改动清单与配置 Schema

### 5.1 新增文件清单

| 文件路径 | 职责与核心内容 |
|---|---|
| `src/lead_lag/mod.rs` | 模块入口与纯数据类型：`LeaderMode`, `PriceSource`, `OrderStyle`, `ExitReason`, `SkipReason`, `BookSample`, `EstimatorSnapshot`, `CostBreakdown`, `LeadLagPlan`, `ActivePosition`, `LeadLagMetrics`, `LeadLagState` |
| `src/lead_lag/estimator.rs` | `LeadLagEstimator`：双所环形盘口样本、微价/中价计算、慢速结构基差 $B_t$（含 `minutes-*.csv` 预热）、统一网格重采样与多滞后 CCF/LLR、脉冲跟随实证追踪器（$\hat{\beta}$, $p_{\text{hit}}$, $\hat{\tau}_{\text{lag}}$）、滚动波动率 $\hat{\sigma}$ |
| `src/lead_lag/cost.rs` | `CostModel` & `plan_lead_lag`：真实 L2 `walk_depth` 双边滑点与吃单/挂单费率模型、经济价格边界 $P_{\text{econ}}$、动态定容与防追高 IOC 限价计算 |
| `src/lead_lag/signal.rs` | 纯函数 `evaluate_entry`（含 `armed` 持续性与回撤过滤）与 `evaluate_exit`（P1–P5 严格优先级退出判定） |
| `src/lead_lag/state.rs` | `ll-state-<SYM>.json` 原子读写、重启加载与 `ll-trades(-rs)-<SYM>.csv` 交易明细表写入（含信号指标、成本拆解、退出原因、持仓时长、净盈亏、SHADOW 延迟列） |
| `src/lead_lag/engine.rs` | `impl Engine` 运行时桥接：`ll_init`, `ll_on_book_update`, `ll_evaluate`, `ll_execute_entry`, `ll_execute_exit`, `ll_on_reconcile`, `ll_shutdown_flatten`, `ll_status_suffix` |
| `config-lead-lag.example.yaml` | 完整的 Lead-Lag 示例配置（带清晰中文/英文注释与保守占位参数） |
| `tests/k_lead_lag_unit.rs` | 领先性估计器、基差剥离、成本/滑点/费率模型、入场信号与 P1–P5 退出纯逻辑单元测试 |
| `tests/l_lead_lag_engine.rs` | 基于 `TestClock` + `f_stubs`/`g_stubs` 的确定性引擎集成测试（含开仓→止盈/提早止损/时间止损/断流平仓/熔断/对账/停机平仓） |
| `tests/m_lead_lag_shadow.rs` | Lead-Lag `--shadow` 端到端冒烟测试（验证 P0 零写入隔离、模拟成交闭环、独立持仓不被 mirror 抹零、以及离线回放 `bbo` 格式样本验证） |

### 5.2 现有文件最小侵入修改清单

| 文件路径 | 修改内容 | 回归风险评估 |
|---|---|---|
| `src/lib.rs` | 新增 `pub mod lead_lag;` | 零影响 |
| `src/venue/mod.rs` | `Venue` trait 新增带默认实现的 `fn maker_fee_bps(&self) -> f64 { 0.0 }` | 零破坏，所有现有 stub 无需修改 |
| `src/venue/hl.rs`, `src/venue/lighter.rs`, `src/shadow.rs` | 覆写 `maker_fee_bps()` 返回 `self.conf.maker_fee_bps` / `self.inner.maker_fee_bps()` | 零影响 |
| `src/config.rs` | ① `VenueConf` 新增 `maker_fee_bps: f64`（YAML 键 `entropy.maker_fee_bps` / `hedge.maker_fee_bps`，默认 `0.0`）；② 新增 `LeadLagConf` + `lead_lag_conf()` 校验逻辑；③ `SCHEMA` 新增 `"lead_lag"` 顶层段；④ `Config` 新增 `pub lead_lag: LeadLagConf`；⑤ 若 `lead_lag.enabled && single_leg.enabled` 报 `ConfigError`；⑥ 当 `lead_lag.enabled == true` 时，`thresholds.{midline_bps,upper_bps,lower_bps}` 变为可选（缺省 `0.0 / 30.0 / 30.0`），`lead_lag.enabled == false` 时保持原必填校验不变 | **注意**：`tests/b_config.rs:196` 与 `401` 断言了顶层 `valid:` 键列表字符串，需同步更新该 2 处预期字符串以包含 `lead_lag` |
| `src/limits.rs` | 仅当 `cfg.lead_lag.enabled == true` 时，按 `hard_limits.yaml` 钳制 `lead_lag.max_position_usd`、`lead_lag.max_order_notional_usd`、`lead_lag.daily_loss_stop_usd`（读取已存在于 `hard_limits.example.yaml` 的 `daily_loss_stop_usd`），并跳过对 `no_loss_exit` 的强制开启警告或保持兼容（建议保持 `limits::enforce` 对非 lead_lag 配置的输出 100% 字节一致） | 零破坏现有 `tests/b_config.rs` hard limits 测试 |
| `src/engine/mod.rs` | ① `Engine` 新增 `pub ll: RefCell<crate::lead_lag::LeadLagState>`；② `PathPlan` 新增 `ll_trades_csv`、`ll_state_json` 并纳入 `write_paths()`（自动受 `assert_shadow_safe()` 约束）；③ `notify_fn()` 中在 `cfg.lead_lag.enabled` 时同步调用 `eng.ll_on_book_update(stamp.venue, stamp.recv_ts)` | `lead_lag.enabled == false` 时仅一次 bool 判断，无性能/语义变化 |
| `src/engine/startup.rs` | `run_inner` 在 `cfg.lead_lag.enabled` 时：打印 `[LL] LEAD-LAG` 启动横幅、跳过 `lots_init()` 改调 `ll_init().await`、按需跳过仅用于双腿的 `midline_loop`（或保留无害）；跳过 `net.abs() > net_tol` 触发对冲 | 仅在 `lead_lag.enabled` 分支生效 |
| `src/engine/scan.rs` | `evaluate()` 入口判断若 `cfg.lead_lag.enabled` 则直接 `return self.ll_evaluate().await;` | 双腿 `_scan` 24 门完全不动 |
| `src/engine/hedge.rs` | `maybe_hedge()` 入口判断若 `cfg.lead_lag.enabled` 则 `return Ok(());` | 与现有 `single_leg.enabled` 守卫一致 |
| `src/engine/reconcile.rs` | ① `reconcile_positions()` 在 `mode.is_shadow() && !strict && cfg.lead_lag.enabled` 时不运行 mirror 覆盖，保留模拟持仓（仅做连通性探测）；② `reconcile_venue()` 采纳链上仓位后若 `cfg.lead_lag.enabled` 则通知 `ll_on_reconcile(v, r)` | 不影响双腿模式与既有 shadow reconcile 测试 |
| `src/engine/shutdown.rs` | `shutdown()` 在 `cfg.lead_lag.enabled` 时改调 `ll_shutdown_flatten().await`（10s 超时保护） | 双腿停机逻辑完全不动 |
| `src/engine/status.rs` | `status_line()` 在 `cfg.lead_lag.enabled` 时追加 `ll_status_suffix()` | 双腿状态行字节级不变（正则 `_STATUS_RX` 仍兼容） |
| `src/main.rs` | `amain()` 在 `mode.is_shadow() && cfg.lead_lag.enabled` 时自动置 `mirror_cfg = None`、`harness = None` 并打日志 `[SHADOW] lead-lag standalone simulation (mirror disabled)` | 避免 standalone shadow 模拟仓位被外部 0 仓位覆盖 |

### 5.3 新增 YAML 配置 Schema（`lead_lag` 段）

```yaml
lead_lag:
  enabled: false                    # true 启用跨所领先性套利；false 保持原双腿对冲套利
  leader_mode: "auto"               # "entropy" | "hedge" | "auto"
  price_source: "mid"               # "mid" | "micro"

  # 领先性实证估计参数
  stats_window_sec: 300.0           # CCF/波动率滚动窗口 (s)
  basis_window_sec: 600.0           # 结构性基差中位数窗口 (s)
  grid_ms: 250                      # CCF 重采样步长 (ms), 范围 50..=2000
  max_lag_sec: 3.0                  # 最大滞后检查窗口 (s)
  stats_refresh_sec: 5.0            # 领先性指标重算间隔 (s)
  min_grid_samples: 120             # 最少重采样点数（30s @ 250ms）
  min_basis_samples: 30             # 最少基差秒级样本数
  require_empirical_edge: true      # 是否强制要求实证统计达标
  min_llr: 1.30                     # 最小领先-滞后比 LLR
  min_lead_corr: 0.15               # 最小峰值互相关 rho*
  min_impulse_samples: 10           # 启用实证 beta/hit_rate 门槛的最小脉冲事件数
  min_follow_beta: 0.35             # 最低跟随捕获比例
  min_hit_rate: 0.50                # 最低覆盖成本命中率
  prior_beta: 0.65                  # 冷启动保守捕获比例先验
  beta_cap: 0.85                    # 捕获比例预测上限（防过度乐观）
  empirical_horizon_sec: 5.0        # 脉冲跟随观察窗口 (s)
  empirical_max_events: 100         # 实证事件环形队列上限

  # 入场信号与成本参数
  impulse_window_sec: 1.0           # 领先端方向脉冲回看窗口 (s)
  min_impulse_bps: 5.0              # 领先端最小方向变动幅度 (bps)
  min_impulse_zscore: 1.5           # 脉冲最小 Z-score (0 = 关闭)
  vol_floor_bps: 1.0                # 波动率下限防除零 (bps)
  signal_persist_sec: 0.10          # 信号持续确认时间 (s)
  max_leader_retrace_frac: 0.30     # 确认期内领先端最大允许回撤比例
  min_disloc_bps: 4.0               # 最小残余偏离 (bps)
  max_follower_caught_frac: 0.40    # 跟随端最大已追赶比例
  min_net_edge_bps: 2.0             # 扣除双边费率+真实L2滑点+缓冲后的最小净期望收益 (bps)
  latency_slip_buffer_bps: 1.0      # 延迟/逆向选择额外安全缓冲 (bps)
  entry_slippage_bps: 2.0           # 入场 IOC 相对边际档位额外滑点 (bps，仍受经济边界钳制)
  max_follower_spread_bps: 15.0     # 跟随端最大允许买卖价差 (bps)
  max_leader_spread_bps: 15.0       # 领先端最大允许买卖价差 (bps)
  max_volatility_bps: 40.0          # 领先端最大允许脉冲期波动率 (bps，防极端闪崩)

  # 仓位与退出（止盈/提早止损/时间止损）
  max_position_usd: 200.0           # 跟随端最大持仓名义值（受 hard_limits 钳制）
  max_order_notional_usd: 100.0     # 单笔开仓最大名义值（受 hard_limits 钳制）
  min_hold_sec: 0.25                # 偏离消失退出的最短观察期 (s)
  max_hold_sec: 10.0                # 最大持仓时间止损 (s)
  adaptive_timeout_mult: 0.0        # >0 时按 mult * median_lag 自适应缩减时间止损
  take_profit_bps: 12.0             # 止盈净收益上限 (bps)
  tp_capture_frac: 0.75             # 动态止盈目标 = clamp(frac * expected_move, min_tp, tp)
  min_tp_bps: 1.5                   # 最低有效止盈净收益 (bps)
  converge_exit_bps: 1.0            # 残余偏离收敛至该阈值内且 >= min_tp_bps 即止盈
  trailing_activate_bps: 4.0        # 移动止盈激活门槛 (0 = 关闭)
  trailing_drawdown_bps: 2.0        # 移动止盈回撤锁定阈值 (bps)
  leader_reversal_stop_bps: 3.0     # 领先端反向移动提早止损阈值 (bps)
  leader_retrace_stop_bps: 5.0      # 领先端从持仓极值回撤提早止损阈值 (bps)
  disloc_vanish_bps: 0.5            # 残余偏离消失提早平仓阈值 (bps)
  adverse_stop_bps: 8.0             # 跟随端可执行净亏损硬止损阈值 (bps)
  exit_slippage_bps: 4.0            # 正常止盈平仓滑点 (bps)
  stop_slippage_bps: 15.0           # 止损/反转/超时平仓初始滑点 (bps)
  max_exit_slippage_bps: 50.0       # 平仓升级重试滑点上限 (bps)
  exit_retry_sec: 0.30              # 平仓未完全成交重试间隔 (s)
  max_exit_retries: 5               # 平仓连续失败告警阈值
  leader_stale_exit_sec: 2.0        # 持仓期间领先端行情过期应急平仓阈值 (s)

  # 冷却与风控熔断
  post_trade_cooldown_sec: 2.0      # 正常平仓后冷却 (s)
  post_loss_cooldown_sec: 10.0      # 亏损平仓后冷却 (s)
  max_consecutive_losses: 4         # 连续亏损触发暂停笔数 (0 = 关闭)
  loss_cooldown_sec: 300.0          # 连亏暂停时长 (s)
  daily_loss_stop_usd: 50.0         # UTC 日内亏损硬熔断 (受 hard_limits.daily_loss_stop_usd 钳制)
  flatten_on_shutdown: true         # 优雅停机时自动平掉跟随端持仓
```

**配置校验规则（`lead_lag_conf`，仅在 `enabled == true` 时做严格范围检查，非法报 `ConfigError` 退出码 2）**：
- `leader_mode` 必为 `"entropy" | "hedge" | "auto"`；`price_source` 必为 `"mid" | "micro"`；
- `single_leg.enabled` 与 `lead_lag.enabled` 不可同时为 `true`；
- `grid_ms` in `50..=2000`；`max_lag_sec * 1000.0 >= grid_ms`；`stats_window_sec > max_lag_sec`；`basis_window_sec > 0`；
- `min_impulse_bps > 0`, `min_disloc_bps > 0`, `min_net_edge_bps > 0`, `impulse_window_sec > 0`；
- `0.0 < prior_beta <= beta_cap <= 1.5`, `0.0 <= max_follower_caught_frac < 1.0`, `0.0 <= max_leader_retrace_frac < 1.0`；
- `max_order_notional_usd > 0`, `max_position_usd >= max_order_notional_usd`（或 `max_position_usd == 0` 表示只平不开）；
- `0.0 <= min_hold_sec < max_hold_sec`；`adverse_stop_bps > 0`, `leader_reversal_stop_bps > 0`, `take_profit_bps >= min_tp_bps > 0`；
- `exit_slippage_bps >= 0`, `stop_slippage_bps >= exit_slippage_bps`, `max_exit_slippage_bps >= stop_slippage_bps`；
- `daily_loss_stop_usd > 0`, `leader_stale_exit_sec > 0`。

### 5.4 Lead-Lag 交易记录 CSV（`ll-trades-<SYM>.csv` / SHADOW `ll-trades-rs-<SYM>.csv`）

每笔完整往返（或部分平仓）记录一行，字段清晰可回测对账：
```
ts,pos_id,leader,follower,side,exit_reason,qty,entry_px,exit_px,hold_sec,
leader_move_bps,disloc_at_entry_bps,est_beta,exp_net_bps,book_rt_cost_bps,
entry_fee_bps,exit_fee_bps,gross_pnl_usd,fee_usd,net_pnl_usd,net_pnl_bps,
daily_pnl_usd[,book_update_ts,decided_ts]
```

---

## 6. 测试计划与 `--shadow` 模拟盘验收标准

### 6.1 单元测试（`tests/k_lead_lag_unit.rs`）

1. **配置与硬上限校验**：
   - `lead_lag` 合法配置解析、缺省默认值、`leader_mode` / 数值边界非法值报 `ConfigError`；
   - `lead_lag.enabled && single_leg.enabled` 互斥报错；
   - `hard_limits.yaml` 强制钳制 `max_position_usd`、`max_order_notional_usd`、`daily_loss_stop_usd`；未登记品种钳制为 `0`；
   - `lead_lag.enabled == false` 时原有配置与 hard limits 行为 100% 不变。
2. **领先性估计器 (`LeadLagEstimator`)**：
   - 构造合成延迟序列（`Entropy` 领先 `Hedge` 500ms）：验证 $\rho_{E\to H}(\ell=2) > 0.7$、$\text{LLR}_{E\to H} \gg 1.3$、`auto` 模式正确选出 `Entropy`；反转延迟方向（`Hedge` 领先 `Entropy`），验证选出 `Hedge`；
   - 独立白噪声/同步无延迟序列：`auto` 模式返回 `None`（不交易）；
   - 结构性基差剥离：当两所存在稳定 `-10 bps` 基差时，验证 $B_t \approx -10$，静止时 `disloc_bps ≈ 0`，领先端上涨 `+8 bps` 时 `disloc_bps ≈ +8 bps`；
   - 实证脉冲追踪器：验证命中率 $p_{\text{hit}}$、捕获比例 $\hat{\beta}$、先验收缩权重与冷启动保护。
3. **成本与深度滑点模型 (`CostModel` & `plan_lead_lag`)**：
   - 多档 L2 盘口（薄 L1 + 深 L2）：验证 `walk_depth` 双边精确计入买一卖一价差 + 深度滑点 + `taker_fee_bps` / `maker_fee_bps`（手算黄金值比对，容差 `< 1e-9`）；
   - 验证吃单费率变高或盘口变薄时，自动缩量或拒绝开仓（`InsufficientNetEdge`）；
   - 验证入场 IOC 限价严格受经济边界钳制且 `px_round` 方向向内（Long 向下、Short 向上）。
4. **入场信号与五级退出状态机 (`signal.rs`)**：
   - 脉冲未达标 / Z-score 不足 / 持续期未满 / 领先端回撤超限 / 跟随端已追赶超过 40% / 价差过宽 → 全部精确返回对应 `SkipReason`；
   - 退出优先级测试：同时触发 P1+P4 或 P2+P3 时严格按 P1 > P2 > P3 > P4 > P5 触发；
   - 验证 `LeaderReversal`、`DislocVanish`、`AdverseStop`、`TakeProfit`、`TrailingTP`、`TimeoutExit`、`LeaderStale` 每条路径的精确边界。

### 6.2 确定性引擎集成测试（`tests/l_lead_lag_engine.rs`）

使用 `tokio::time::pause()` + `clock::TestClock` + `f_stubs` / `g_stubs` 构造全流程确定性场景：
1. **完整盈利闭环（Long & Short）**：领先端跳涨 → 持续确认 → 跟随端 IOC 成交（`reduce_only=false`）→ 跟随端补涨收敛 → 止盈平仓（`reduce_only=true`）→ `ActivePosition` 清空、状态文件持久化、CSV 净收益扣除手续费后精确吻合；确认 **Leader 交易所零下单**且 `maybe_hedge` 不误触发对冲。
2. **领先端反转提早止损闭环**：入场后领先端立刻反向下跌 `-4 bps`（跟随端尚未跌）→ 立刻触发 `LeaderReversal` 平仓，验证实际亏损显著小于硬止损幅度。
3. **硬止损与时间止损闭环**：跟随端反向跳空触发 `AdverseStop`；跟随端横盘超过 `max_hold_sec` 触发 `TimeoutExit`；验证部分成交时自动升级滑点重试直至平清。
4. **风控与熔断闭环**：
   - 强平距离不足 / 自由保证金不足 → `risk_gate_leg` 拦截开仓；
   - 领先端喂价断流超 `leader_stale_exit_sec` → 持仓时立即 `LeaderStale` 应急平仓；
   - 连续亏损达到 `max_consecutive_losses` → 进入冷却期拒绝新单；
   - 累计亏损触及 `daily_loss_stop_usd` → 触发 `halted = true` + 平仓；
   - 停机信号 `request_stop()` → 持仓状态下自动 `flatten_on_shutdown`（`reduce_only=true`）后再关闭 feeds；
   - 对账同步：链上已平但本地有仓 → 自动清理；Leader 出现非零仓位 → 阻断新开仓并告警。

### 6.3 `--shadow` 模拟盘验收标准（`tests/m_lead_lag_shadow.rs` + 历史数据回放）

1. **进程级 `--shadow` 冒烟测试**（仿 `tests/i_shadow_smoke.rs` 通过 `main::run_with` 启动完整二进制流程）：
   - 注入合成领先-滞后行情（`FakeVenue` 包裹在 `ShadowVenue` 内，含 `--sim-latency-hedge-ms` 模拟真实延迟）；
   - **P0 安全验收**：`WRITES_REACHED_INNER == 0`、`LIVE_STREAMS_REQUESTED == 0`、不读 `.env`、除 `--log-dir` 外无任何目录被创建或修改；
   - **功能验收**：`engine-rs-<SYM>.log` 出现 `[SHADOW] lead-lag standalone simulation`、领先性就绪日志、开仓 `[LL-OPEN]`、模拟成交 `[SIM]`、平仓 `[LL-CLOSE]`；`ll-trades-rs-<SYM>.csv` 存在且含延迟列 `book_update_ts,decided_ts`；确认模拟持仓在 30s 周期后**不会被 mirror 覆写清零**；
   - **退出码 0**，停机日志正确输出。
2. **只读真实样本格式兼容性验证（不依赖外网、不写 `/home/jackwu321/dex-arb`）**：
   - 编写离线回放测试/helper，按 `bbo-<SYM>.csv` 9 列格式驱动 `LeadLagEstimator` + `CostModel` + `signal`（测试夹具内嵌真实采样片段，确保在任何无外部数据的 CI 环境下也能稳定跑通 `cargo test`），验证可正确识别领先性方向、计算基差与成本并输出统计摘要。
3. **回归验收红线**：
   - `cargo test` 全量通过（包含所有原 `a_`..`j_`、`r_` 测试，以及新增 `k_`、`l_`、`m_` 测试）；
   - `cargo clippy --all-targets` 无新增错误/严重警告；
   - `cargo fmt --check` 通过（或保持仓库一致格式）。

---

## 7. 待 `@claude` 确认的对齐点

请 `@claude` 审阅上述方案并确认以下细节（如有不同意见请通过 Yobiru 回复讨论）：

1. **配置切换方式**：新增独立顶层段 `lead_lag`（而非复用 `single_leg`），并同步更新 `tests/b_config.rs` 第 196、401 行的顶层有效键列表断言，是否同意？
2. **执行方式分期**：v1 统一走现有 `Venue::send_taker`（IOC 限价，带经济边界防追高与平仓滑点升级），同时在 `VenueConf` 与 `CostModel` 中完整支持 `taker_fee_bps` + `maker_fee_bps` 建账，暂不改动 Lighter Go FFI 增加挂单撤单接口，是否同意？
3. **实证冷启动策略**：默认 `require_empirical_edge: true` + `prior_beta` 线性收缩，在 `--shadow` 或单元测试中可通过配置项显式调节窗口/开关，是否合理？
4. **Shadow 独立模式**：当 `lead_lag.enabled == true` 且处于 `--shadow` 时，自动关闭 live-bot mirror 并在 `reconcile` 中保持模拟持仓不被链上 0 仓位覆写，是否认可？
