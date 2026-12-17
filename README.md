# pg2dm-sync

轻量级、单静态二进制（`CGO_ENABLED=0`）PostgreSQL 至达梦数据库（DM8）整实例准实时归档同步工具。

## 核心能力

- **整实例自动发现 & 双 Publication 模式**：自动发现业务库，规范化 63 字节槽名，支持 `for_all_tables` 与 `explicit_tables`（新表即时回填零漏数），过滤 `UNLOGGED`、物化视图、外部表、子分区及生成列。
- **双模式零长事务存量初始化**：
  - 中小库：`export_snapshot` 多协程并发 `COPY`，异常断连自动清理并回退重置；
  - 大规模库表（≥50GB / ≥1000万行）：Keyset 游标（主键或 `UNIQUE NOT NULL` 降级键，严禁 `ctid`）+ `_pg2dm_signal` 单通道内联屏障回填，消除存量/增量并发删行复活与 `UnchangedToast` 丢大字段风险，收尾异步在线建兼容二级索引（`CREATE INDEX ... ONLINE`）。
- **端到端 Pebble 持久化缓冲**：双 LSN（`confirmed_lsn` / `applied_lsn`）、双阈值大事务流式溢写（行数 + 字节）、`DeleteRange + Compact` 防墓碑假死锁、崩溃尾部自愈。
- **达梦 DM8 深度兼容**：自动探测 `SF_GET_PARA_VALUE`（`LENGTH_IN_CHAR`、`COMPATIBLE_MODE`、`PAGE()`、`UNICODE()`），8188 字节物理上限与宽表行保护、显式 `CAST` `MERGE INTO`、`[][]any` 批量数组绑定、无主键表 `ROWID` 子查询 + `DBMS_LOB.COMPARE`。
- **完整运维可观测**：8 态同构 `pg2dm_worker_state`、Bearer 鉴权 Admin HTTP API（含运行时动态调速、DLQ 重放/清理、`resync` 二次确认与审计）、滞后门禁与统一 UTC 冻结窗口对账。

## 编译与测试

```bash
# 运行全部单元测试（含并发竞态检查）
go test -race ./...

# 纯 Go 静态编译
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o syncd ./cmd/syncd

# 启动运行（密钥通过环境变量注入，勿硬编码配置文件）
export PG2DM_ADMIN_TOKEN="..."
export PG_SYNC_PASSWORD="..."
export DM_ARCHIVE_PASSWORD="..."
./syncd -config configs/config.example.yaml
```
