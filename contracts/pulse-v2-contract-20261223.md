pulse-v2 接口契约（全场脉搏生产版 v2）
文档版本：pulse.v2（2026-12-23）
生产者：本地 Windows 独立程序 tick-live-pilot v2（读本地通达信 TQ，不并入鳄鱼派 gator_v2）
传输通道：本地 Ninja 代理（东京节点）→ HF 2号私有仓 skyLouis/tick-live-pilot（不走 SakuraFrp 隧道）
消费者：云端鳄鱼云哨（gator.ygames001.cloud）、Archer 夜间对账脚本（recon-20261223）、数据湖归档任务
核心约束：单轮全场 5575 只快照扫描耗时约 44 秒；HF 提交中位 9.1 秒、最长 24.6 秒；板块指数严格保留 TQ 原始字段，不做成分映射、不做板块聚合（Yue定）。
1. HF 仓库路径、文件命名与原子发布规则
HF 2号私有仓 skyLouis/tick-live-pilot（dataset 类型）采用以下固定目录契约：

| 路径 | 写入频率 | 用途 | 消费方 |
| live/latest.json.gz | 每分钟覆写 | 最新一帧全市场快照与分钟差分 | 鳄鱼云哨实时轮询 |
| live/latest_meta.json | 每分钟覆写（无压缩，约1KB） | 轻量心跳、鲜活度与置信探针（消费方先读此文件） | 鳄鱼云哨、置信状态机 |
| live/archive/YYYY-MM-DD/HHMM.json.gz | 每分钟追加写入（不可变） | 当日历史分钟归档（例如 2026-12-23/0935.json.gz） | Archer 夜间对账、补漏回放 |
1.1 原子发布与写入顺序（防止消费方读到半成品或错帧）
本地异步上传线程优先在单次 HF commit 中原子提交三个文件：live/archive/YYYY-MM-DD/HHMM.json.gz、live/latest.json.gz、live/latest_meta.json。
若因拆分提交无法合并，必须严格遵守顺序：先写 archive/HHMM.json.gz → 再覆写 latest.json.gz → 最后覆写 latest_meta.json。
消费方轮询策略：先拉 latest_meta.json（体积小、延迟低），对比 seq_id 或 bucket 有变化时，再拉取 latest.json.gz；单帧 gzip 大小控制在 ~100KB。
失败与重试队列：本地维护内存/SQLite 有界重试队列（上限 10 帧，先进先出淘汰最旧帧）。网络瞬断时，新的一分钟采样不阻塞，优先保证 live/latest.json.gz 与 latest_meta.json 推送最新帧，队列中滞后帧仅补传 live/archive/YYYY-MM-DD/HHMM.json.gz，绝不用旧帧覆盖 latest.json.gz。
1.2 绝对时点调度与降频避让规则
交易时段绝对时点触发：连续竞价 09:31~11:30、13:01~15:00 每分钟整点（:00 秒）启动扫描，单轮耗时约 44 秒，约在 :44 秒完成快照并入队异步上传。
集合竞价降频让路（09:15~09:29）：仅每 3 分钟采样一次（09:15、09:18、09:21、09:24、09:27、09:29），为本地鳄鱼派 8643 竞价抓数让出 TQ 负载。
鳄鱼派 8643 健康探针避让：每轮采样前请求 http://127.0.0.1:8643/health（超时 500ms）。若返回繁忙/超时，自动切换降频模式（每 2 分钟采样一次），并在 latest_meta.json 中标记 gator_8643_ok=false 与 throttle_mode="GATOR_BUSY"。
2. latest.json.gz 与 archive/HHMM.json.gz 字段定义
JSON 顶层结构（UTF-8 编码，gzip 压缩）：

| 字段名 | 类型 | 必填 | 说明 |
| schema_version |  |  | 固定值 "pulse.v2" |
| seq_id |  |  | 当日单调递增帧序号（从 1 开始，跨日重置） |
| trade_date |  |  | 交易日，格式 "YYYY-MM-DD" |
| bucket |  |  | 所属分钟桶，格式 "HH:MM"（如 "09:35"，对应 09:35:00 启动的扫描） |
| ts_start |  |  | 本轮扫描启动时间，ISO8601 带东八区偏移（如 "2026-12-23T09:35:00.120+08:00"） |
| ts_end |  |  | 本轮扫描结束时间，ISO8601 带东八区偏移 |
| scan_ms |  |  | 本轮 TQ 逐只取数总耗时（毫秒，正常约 40000~46000） |
| stock_count |  |  | rows 数组长度 |
| gator_8643_ok |  |  | 本轮启动前 8643 健康探针是否正常 |
| tq_ok |  |  | 本轮 TQ 连接与取数是否正常 |
| indices |  |  | 主要指数快照（保留 TQ 原始字段） |
| sector_indices |  |  | 板块指数快照（保留 TQ 原始字段，不做成分映射与聚合） |
| rows |  |  | 全市场个股快照与 1 分钟差分（约 5575 条） |
2.1 rows 个股对象字段定义（含 dt_s 与 inside/outside 差分）
| 字段名 | 类型 | 单位 / 口径 | 必填 | 差分与异常规则 |
| code |  |  |  | 统一去除市场前缀/后缀，保留沪深有效代码（北交所如进入须由消费方按代码段剔除） |
| dt_s |  |  |  | 该票实际取数时刻相对 ts_start 的整数秒偏移：int(ts_stock - ts_start)，用于盘后对齐逐笔与剥离 44 秒扫描错位 |
| price |  |  |  | 最新价（停牌无成交取昨收） |
| open |  |  |  | 今开盘价 |
| high |  |  |  | 日内最高价 |
| low |  |  |  | 日内最低价 |
| pre_close |  |  |  | 昨收盘价 |
| volume |  |  |  | TQ 原始当日累计成交量（单位：手） |
| amount |  |  |  | TQ 原始当日累计成交额（单位：万元） |
| inside |  |  |  | TQ 原始当日累计内盘（主动卖，单位：手） |
| outside |  |  |  | TQ 原始当日累计外盘（主动买，单位：手） |
| d_volume |  |  |  | 当前帧 volume - 上一帧 volume；若为当日首帧取当前累计值；若因异常回退出现负值则钳位为 0 并记录 diff_clamped=true |
| d_amount |  |  |  | 当前帧 amount - 上一帧 amount；规则同 d_volume |
| d_inside |  |  |  | 当前帧 inside - 上一帧 inside；规则同 d_volume |
| d_outside |  |  |  | 当前帧 outside - 上一帧 outside；规则同 d_volume |
2.2 跨午休与首帧差分边界规则（必须严格按此编码）
早盘首帧（09:31）：以 09:29 集合竞价末帧为前值计算差分；若无 09:29 帧，则 d_volume = volume，d_amount = amount，d_inside = inside，d_outside = outside。
午盘首帧（13:01）：前值必须是 11:30 末帧的累计状态（本地内存持久化至磁盘 state_cache.json，防止午休重启丢失基准）；严禁在 13:01 将累计值当成 1 分钟差分写入。
程序盘中重启恢复：重启后从 state_cache.json 恢复同日上一帧累计值；若上一帧距今超过 3 分钟，首帧标记 diff_gap=true 且消费方不将该帧差分计入 5 分钟放量排行。
2.3 indices（主要指数）与 sector_indices（板块指数）原始字段定义
严格保留 TQ 原始字段，严禁在本地程序内做个股到板块的成分映射或二次聚合。

indices 至少包含：000001（上证指数）、399001（深证成指）、399006（创业板指）、000688（科创50）、000300（沪深300）、000852（中证1000）、399303（国证2000）。

indices 与 sector_indices 统一对象结构：

| 字段名 | 类型 | 单位 / 说明 | 必填 |
| code |  | TQ 原始指数/板块代码（如 "000001"、"880301"） |  |
| name |  | TQ 原始中文名称 |  |
| price |  | 最新点位 |  |
| pre_close |  | 昨收点位 |  |
| pct_chg |  | 涨跌幅（百分比，如 1.25 表示 +1.25%） |  |
| volume |  | 当日累计成交量（手） |  |
| amount |  | 当日累计成交额（万元） |  |
| d_volume |  | 1 分钟成交量差分（手） |  |
| d_amount |  | 1 分钟成交额差分（万元） |  |
| inside |  | 当日累计内盘（若 TQ 板块指数无此字段则填 null） |  |
| outside |  | 当日累计外盘（若 TQ 板块指数无此字段则填 null） |  |
| dt_s |  | 相对 ts_start 的采样秒偏移 |  |
3. latest_meta.json 字段定义与置信探针规则
云端云哨每 30~60 秒优先拉取 live/latest_meta.json（无压缩 JSON），用于计算 pulse_age 与驱动置信状态机。

| 字段名 | 类型 | 必填 | 说明 |
| schema_version |  |  | 固定值 "pulse.v2" |
| seq_id |  |  | 与最新 latest.json.gz 严格一致的帧序号 |
| trade_date |  |  | "YYYY-MM-DD" |
| bucket |  |  | 最新帧分钟桶 "HH:MM" |
| ts_start |  |  | 扫描起点 ISO8601（带 +08:00） |
| ts_end |  |  | 扫描终点 ISO8601（带 +08:00） |
| ts_upload_utc |  |  | 本地发起 HF 提交前的 UTC 时间戳（ISO8601，如 "2026-12-23T01:35:46Z"） |
| scan_ms |  |  | 本轮扫描耗时（毫秒） |
| last_commit_ms |  |  | 上一轮 HF commit 实际耗时（毫秒） |
| stock_count |  |  | 本帧有效个股行数 |
| index_count |  |  | indices 数量 |
| sector_count |  |  | sector_indices 数量 |
| gator_8643_ok |  |  | 鳄鱼派 8643 健康探针状态 |
| tq_ok |  |  | 本地 TQ 连接与登录状态 |
| throttle_mode |  |  | 采样模式枚举："NORMAL" / "AUCTION_3M" / "GATOR_BUSY_2M" |
| retry_queue_len |  |  | 本地待补传 archive 重试队列当前长度（>3 提示网络拥堵） |
| archive_path |  |  | 对应归档文件相对路径（如 "live/archive/2026-12-23/0935.json.gz"） |
| payload_sha256 |  |  | latest.json.gz 的 SHA256 前 16 位，供完整性校验 |
3.1 pulse_age 计算公式（在云端消费方计算，不在本地写死）
基准时间：云端 VM（Archer）使用 NTP 同步后的当前 UTC 时间 now_utc。
计算公式：pulse_age_sec = max(0, int((now_utc - parse_iso(ts_end)).total_seconds()))。
设计意图：为什么用 ts_end 而非 ts_upload_utc：ts_end 反映数据在交易所行情上的真实时间点；若本地上传卡顿 3 分钟，pulse_age_sec 会如实反映 180+ 秒延迟，防止假绿灯。
盘中有效校验窗口：仅在交易时段（09:31~11:32、13:01~15:02）检查 pulse_age_sec；午休（11:32~13:01）与盘后冻结最后一帧状态不报超时。
3.2 消费方置信探针与四级状态机映射（云哨输出给罗盘）
| 置信态 | 判定条件 | 看板与纪律联动 |
| C3（全量绿灯） | pulse_age_sec <= 120 且 tq_ok=true 且 stock_count >= 5000 且云哨多源一致 且昨日已复盘 | 正常执行 L1 仓位带与 09:35/10:30 解禁协议 |
| C2（本地降级黄灯） | pulse_age_sec > 300 或 tq_ok=false 或 stock_count < 4500（本地未开机/Ninja断/TQ未登），但云哨（含hithink）正常 | 自动切全天候云端模式；仓位上限减半且封顶 30%；锁死 10:30 二级加仓；标记当日盘后补湖 |
| C1（源冲突橙灯） | 本地失效且云端仅剩单源，或全场脉搏与云哨全市场成交额/指数偏差 >2% 持续 2 个 5 分钟桶 | 禁止新开仓与加仓，仅允许人工按止损线减仓 |
| C0（锁死红灯） | 云端全挂，或昨日未在罗盘提交每日复盘 | 解禁按钮全部置灰，强制只出不进 |
4. 消费方 5 分钟窗口聚合规则
因单轮扫描存在 0~44 秒的 dt_s 错位 + 约 1 分钟云端提交延迟，消费方严禁按 1 分钟粒度直接触发个股买点，必须按以下 5 分钟窗口规则消费：

桶边界定义（A股左开右闭）：
09:31~09:35 归入 09:35 桶；09:36~09:40 归入 09:40 桶；依此类推至 11:30；下午 13:01~13:05 归入 13:05 桶至 15:00。
换算公式：bucket_min = ((hh * 60 + mm - 1) // 5 + 1) * 5。
5 分钟量额与主动买卖聚合：
个股与板块 5 分钟成交额 = 桶内各帧 d_amount 之和（仅计入 diff_gap != true 的帧）。
全市场 5 分钟主动买盘占比 = sum(沪深个股 d_outside) / sum(沪深个股 d_outside + d_inside)。
板块 5 分钟成交额占比 = 该板块 5 分钟 d_amount / 所有板块 5 分钟 d_amount 之和。
桶内缺失容忍规则：
正常 5 分钟桶应含 5 帧；实收 >= 4 帧视为有效桶（VALID）；实收 2~3 帧标记 PARTIAL（仅可看方向，不触发放量 Top50 报警）；实收 <= 1 帧视为无效桶（INVALID）。
明确禁用场景：
禁止用于分钟级打板/追涨买点触发；
禁止用于精确秒级 VWAP 突破判定；
仅用于 L2 市场节奏监测、L3 板块资金地图（5分钟及以上）、L4 放量异动与拥挤/避雷雷达。
5. 联调样例（可直接作为单元测试 Fixture）
5.1 latest_meta.json 样例
{
  "schema_version": "pulse.v2",
  "seq_id": 5,
  "trade_date": "2026-12-23",
  "bucket": "09:35",
  "ts_start": "2026-12-23T09:35:00.050+08:00",
  "ts_end": "2026-12-23T09:35:43.820+08:00",
  "ts_upload_utc": "2026-12-23T01:35:44.100Z",
  "scan_ms": 43770,
  "last_commit_ms": 9120,
  "stock_count": 5575,
  "index_count": 7,
  "sector_count": 88,
  "gator_8643_ok": true,
  "tq_ok": true,
  "throttle_mode": "NORMAL",
  "retry_queue_len": 0,
  "archive_path": "live/archive/2026-12-23/0935.json.gz",
  "payload_sha256": "a3f91c2b88d04e71"
}
5.2 latest.json.gz 解压结构样例（精简）
{
  "schema_version": "pulse.v2",
  "seq_id": 5,
  "trade_date": "2026-12-23",
  "bucket": "09:35",
  "ts_start": "2026-12-23T09:35:00.050+08:00",
  "ts_end": "2026-12-23T09:35:43.820+08:00",
  "scan_ms": 43770,
  "stock_count": 5575,
  "gator_8643_ok": true,
  "tq_ok": true,
  "indices": [
    {
      "code": "000001",
      "name": "上证指数",
      "price": 3352.18,
      "pre_close": 3340.10,
      "pct_chg": 0.36,
      "volume": 41250000,
      "amount": 5123400.5,
      "d_volume": 7820000,
      "d_amount": 962100.2,
      "inside": null,
      "outside": null,
      "dt_s": 0
    }
  ],
  "sector_indices": [
    {
      "code": "880301",
      "name": "半导体",
      "price": 2410.55,
      "pre_close": 2380.20,
      "pct_chg": 1.28,
      "volume": 3850000,
      "amount": 684200.0,
      "d_volume": 720000,
      "d_amount": 131500.0,
      "inside": 1720000,
      "outside": 2130000,
      "dt_s": 43
    }
  ],
  "rows": [
    {
      "code": "600519",
      "dt_s": 2,
      "price": 1528.00,
      "open": 1522.00,
      "high": 1531.00,
      "low": 1520.50,
      "pre_close": 1520.00,
      "volume": 4820,
      "amount": 73649.6,
      "inside": 2110,
      "outside": 2710,
      "d_volume": 910,
      "d_amount": 13904.8,
      "d_inside": 390,
      "d_outside": 520
    }
  ]
}
