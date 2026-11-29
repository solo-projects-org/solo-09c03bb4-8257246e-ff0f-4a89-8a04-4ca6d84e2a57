# 电压暂降事件查询 API

按周波号区间查询馈线三相电压暂降事件。FastAPI + SQLite，每条馈线一个数据库文件，
Docker Compose 一键启动。

## 存储格式（v2：一周波一行）

旧版（v1）把同一周波的三相分三行存进 `readings(cycle, phase, value)`，另带
`(cycle, phase)` 主键索引和 `idx_readings_cycle` 两个索引；长期录波下明细和索引增长很快。
现版明细表 `readings_v2(cycle PRIMARY KEY, va, vb, vc)` 一周波只存一行：

- 三相值仍是 SQLite `REAL`（8 字节 IEEE-754 双精度），与 v1 完全同精度，不截断、不量化；
- `cycle` 即 rowid 主键，表本身就是索引，两个二级索引全部省掉；
- 每个周波从「3 行 + 6 个索引项」变成「1 行 + 0 个索引项」。

实测（`tests/test_storage.py::test_new_format_saves_at_least_30_percent_detail_space`，
也可用 `python3 scripts/benchmark_space.py` 复跑）：同一组 10,000 个连续周波写入新旧空库，
明细表和索引合计（SQLite dbstat 按对象统计）：

| 库 | 明细 + 索引字节 | 明细 |
| --- | --- | --- |
| 旧库（v1） | 1,331,200 | `readings` 569,344 + 主键索引 413,696 + `idx_readings_cycle` 348,160 |
| 新库（v2） | 307,200 | `readings_v2` 294,912 + 旧表空壳 3 页 12,288 |

**合计少占 76.9%（要求 ≥30%）**。新库中旧表空壳的 3 个空页也已计入新库一侧。

### 旧库兼容与惰性转换

- **旧库可直接启动**：打开旧库只补建空的 `readings_v2` 表，历史数据原地保留，不做全量迁移。
- **写到历史周波才转换**：每次写入把该周波写进 `readings_v2`，并在同一事务里删掉该周波的
  v1 行——提交后每个写入的周波只留一份明细；未写到的历史周波永远保持 v1 格式。
- **读取自动合并两种格式**：v1 周波缺相（不足三行）仍视为缺号，与旧口径一致；同一周波
  不会同时有两份明细（写入即清旧行）。
- **回执口径不变**：按写入前有无完整读数（v2 行或三行齐全的 v1 行）、数值有无变化区分
  `inserted`（补录）/ `corrected`（更正）/ `unchanged`（未改）；v1 缺相的周波按无完整
  读数计为补录。
- 补齐缺号后暂降连成一段时，增量重算与 `/rebuild` 全量重算返回同一个完整事件，
  即使组成事件的周波分属两种格式（`tests/test_storage.py` 覆盖）。

## 判定规则（实现口径）

| 规则 | 实现 |
| --- | --- |
| 开始 | 任一相 `< 90%` 额定电压即开始事件，该周波为首计入周波 |
| 结束 | 三相均 `>= 92%` 才结束；这个回升周波本身**不计入**事件 |
| 迟滞带 | 90%–92% 之间（至少一相 <92%）不结束事件，且计入事件与各相最低值 |
| 首末计入周波 | `first_cycle` = 第一个 <90% 的周波；`last_cycle` = 最后一个计入的周波 |
| 各相最低电压 | 事件计入周波内 A/B/C 三相各自的最小值（%） |
| 见到回升 | 因三相 >=92% 正常结束 → `true`；因缺号或读数末尾中断 → `false` |
| 缺号 | 缺号处中断在途事件（`recovery_seen=false`）；缺号后的首个周波重新判定是否开始新事件，事件不跨缺号 |
| 读数末尾 | 仍处于暂降中即 `recovery_seen=false` |
| 查询 | 返回与 `[start, end]` 相交的**完整**事件，可只命中事件中间几个周波 |

这些规则集中在 `app/engine.py:detect_events`，阈值常量 `START_THRESHOLD` /
`END_THRESHOLD`。

## 增量重算（补改不全量扫描）

补录/更正一批周波后，事件边界可能移动、合并或拆分。引擎对每一段连续改动：

1. 向左右各扫，停在最近一个**未改动**且三相均 `>=92%` 的周波（它不可能属于暂降，
   足以作为安全边界）、缺号处、或数据两端；
2. 只读取这两个边界之间（含边界周波）的明细；
3. 删除与这段区间相交的旧事件，用明细重新判定并写回。

因此两侧都有“未改动且三相 >=92%”的周波时，重算只读取最近这两个周波及其间的明细。
响应的 `recompute[]` 会如实报出每段实际读取的区间、锚点周波、读取周波数与被替换事件数，
便于核对。例：一个 10000 周波的馈线，在两处各改 1 个周波，只读取 206 个周波
（`tests/test_window.py`）。

## 一致性保证

- **补改失败全回滚**：读数和事件在同一个 `BEGIN IMMEDIATE` 事务里写；重算抛错时整体
  `ROLLBACK`，原读数与旧事件原样保留（`tests/test_engine.py::test_failed_batch_keeps_readings_and_events`）。
  接口返回 500 并说明未提交。
- **一次查询一个已提交快照**：查询在显式读事务里取事件和 `commit_id`，两者来自同一提交；
  响应带 `as_of_commit`。写事务提交后才递增 `commit_id`，读事务不会看到半批次的读数或事件。
- 写入串行化（进程内写锁 + SQLite `BEGIN IMMEDIATE` + busy timeout）；同进程多 worker
  共享写锁，多进程由 SQLite 自身串行化。并发测试见 `tests/test_concurrency.py`。

## 启动

```bash
docker compose up --build -d
curl http://127.0.0.1:8000/health
```

数据落在命名卷 `sag-data`（容器内 `/data`，每条馈线 `<feeder>.sqlite3`）。
端口可用 `SAG_PORT` 覆盖。前端接口文档 `/docs`、`/openapi.json`。

不用容器时：

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
SAG_DATA_DIR=./data uvicorn app.main:app --port 8000
```

## 接口

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| GET | `/api/feeders/{feeder}/events?start=&end=` | 查询与区间相交的完整事件 |
| POST | `/api/feeders/{feeder}/readings` | 批量补录（新周波号）或更正（已有周波号）；body `{"readings":[{"cycle":105,"va":87,"vb":95,"vc":100}, ...]}` |
| GET | `/api/feeders/{feeder}/stats` | 已存周波范围、周波数、事件数、当前 commit |
| GET | `/api/feeders/{feeder}/commit` | 当前已提交版本号 |
| POST | `/api/feeders/{feeder}/rebuild` | 全量重算（运维/校验用） |

- `cycle` 为正整数周波号；同一批内周波号不可重复；三相电压须为 0–200 的有限数。
- 请求体里同名周波号即“更正”，不存在的即“补录”，响应分别列在 `corrected` / `inserted`。

## 试跑补改前后的请求

`scripts/demo.sh` 会对 `DEMO` 馈线依次执行：建 100% 基线 → 查询（补改前）→ 批量加入
105..118 的暂降 → 查询事件中间 → 把 111 周波改回 100% 使事件拆成两段 → 再查询 → 统计。

```bash
docker compose up --build -d
BASE=http://127.0.0.1:8000 ./scripts/demo.sh
```

关键片段（其余输出见脚本；以下为在本机实际运行结果，未用 Docker，端口 8011）：

补改前，查询 103..104（区间与事件不相交）：

```json
{"feeder":"DEMO","cycle_start":103,"cycle_end":104,"as_of_commit":1,"events":[]}
```

补录 A：写入 cycles 105..118（105 只有 A 相 87% 启动；106..116 为暂降体；
117、118 三相 100% 属回升，不计入）：

```json
{
  "feeder": "DEMO", "accepted": 14,
  "inserted": [], "corrected": [105,106,107,108,109,110,111,112,113,114,115,116],
  "unchanged": [117,118], "commit_id": 2,
  "recompute": [{"first_cycle":104,"last_cycle":117,"left_anchor":104,"right_anchor":117,
                 "left_boundary":"anchor","right_boundary":"anchor",
                 "cycles_read":14,"cycles_replaced":0}],
  "events": [{"first_cycle":105,"last_cycle":116,"phases":{"a":62,"b":79,"c":88},"recovery_seen":true}]
}
```

补改后，查询 108..110（只命中事件中间几个周波，但仍返回完整事件）：

```json
{"feeder":"DEMO","cycle_start":108,"cycle_end":110,"as_of_commit":2,
 "events":[{"first_cycle":105,"last_cycle":116,"phases":{"a":62,"b":79,"c":88},"recovery_seen":true}]}
```

更正 B：把 111 周波改回 100%（造成拆分）：

```json
{
  "feeder": "DEMO", "accepted": 1, "inserted": [], "corrected": [111], "unchanged": [],
  "commit_id": 3,
  "recompute": [{"first_cycle":104,"last_cycle":117,"left_anchor":104,"right_anchor":117,
                 "left_boundary":"anchor","right_boundary":"anchor",
                 "cycles_read":14,"cycles_replaced":1}],
  "events": [
    {"first_cycle":105,"last_cycle":110,"phases":{"a":78,"b":79,"c":88},"recovery_seen":true},
    {"first_cycle":112,"last_cycle":116,"phases":{"a":78,"b":79,"c":88},"recovery_seen":true}
  ]
}
```

再查询 100..140，`as_of_commit` 为 3，返回上述两个事件。

## 测试

```bash
pip install -r requirements-dev.txt
python -m pytest tests/ -q
```

覆盖：阈值/迟滞带/回升不计入、缺号与末尾中断、事件合并与拆分、查询区间相交、
失败回滚（读数/事件/提交号一起回滚，含跨两种存储格式）、窗口只读邻域、
随机增量结果与全量重算一致、并发读写不出现半批次/重叠事件、新旧格式空间对比、
旧库直接启动、惰性转换只动写入周波、v1 缺相仍算缺号、混合格式下补缺号后
增量/全量重算结果一致、三相值精度原样往返。

空间基准可单独复跑（只用标准库，不依赖 pytest）：

```bash
python3 scripts/benchmark_space.py            # 默认 10,000 周波，节省 <30% 时退出码非 0
python3 scripts/benchmark_space.py --keep-dir /tmp/sag-bench   # 保留两个库文件便于检查
```
