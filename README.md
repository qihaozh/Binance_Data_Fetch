# Binance Futures Data Fetch

采集 Binance USD-M Futures 的 ETHUSDT 永续行情：

- 1 分钟 OHLCV（历史回补 + 实时）
- Order Book 深度增量聚合为每秒快照
- 数据落地到 Parquet，并在 SQLite 维护索引与 checkpoint

## Quick Start

1. 创建并激活 Python 虚拟环境（推荐 3.11+）
2. 安装依赖：

```bash
pip install -r requirements.txt
```

1. 按需修改配置：

- `src/config/settings.yaml`

1. 启动：

```bash
python src/main.py
```

## 输出目录

- `data/ohlcv/date=YYYY-MM-DD/eth_usdt.parquet`
- `data/order_book/date=YYYY-MM-DD/eth_usdt_T0000.parquet` 到 `eth_usdt_T2300.parquet`
- `data/trade/date=YYYY-MM-DD/eth_usdt_T0000.parquet` 到 `eth_usdt_T2300.parquet`
- `data/metadata.db`

## 字段映射

- `ohlcv`
  - `exchangeTimestamp`, `open`, `high`, `low`, `close`, `volume`
- `order_book`
  - `exchangeTimestamp`, `isBuySide`, `price`, `volume`
- `trade`
  - `exchangeTimestamp`, `ask_price`, `ask_volume`, `ask_numOrders`, `bid_price`, `bid_volume`, `bid_numOrders`
  - 数据源为 `@bookTicker`（买卖一档）
  - Binance 当前接口未返回每侧订单笔数，`ask_numOrders`/`bid_numOrders` 固定写 `0`

## 当前实现说明

- 回补接口：`/fapi/v1/klines`
- 深度初始化：`/fapi/v1/depth`
- 实时流：`@kline_1m`、`@depth@100ms` 与 `@bookTicker`
- 每秒快照是基于深度增量在秒级时间桶内聚合得到

## 历史文件重整

如果历史目录中有大量 `part-*.parquet`，可执行：

```bash
python src/compact_parquet_layout.py
```

重整规则：

- `ohlcv` 按天合并为单文件：`eth_usdt.parquet`
- `order_book` / `trade` 按小时合并：`eth_usdt_THH00.parquet`
