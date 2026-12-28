# Chapter 2: Quickstart

Run a complete local Highway stack (`hw-core` + `hw-adapter-sim` + `hw-tap`) with zero external dependencies:

```bash
# 1. Start the core hub
cargo run --release -p hw-core -- --config deploy/highway.example.toml

# 2. Start the deterministic L2 book & trade simulator
cargo run --release -p hw-adapter-sim -- \
  --shm /tmp/highway-sim/hw-in-sim.ring \
  --rate-hz 10

# 3. Inspect live updates over the binary TCP protocol
cargo run --release -p hw-tap -- \
  --addr 127.0.0.1:7400 \
  --pattern "SIM.*" \
  --keys BID,OFFER,LAST,QTY
```

## Subscribing to L2 Order Books

Use the virtual `OB.` / `OB10.` / `OB20.` prefix to subscribe to depth-clipped order books:

```bash
cargo run --release -p hw-tap -- \
  --addr 127.0.0.1:7400 \
  --pattern "OB5.SIM.SPOT.BTCUSDT"
```

## Running with Live Crypto Exchange Adapters

Configure an `[[adapters]]` SHM ring in your TOML config (for example, `source_id = 21` for `BinanceUsdm`) and attach any of the built-in public exchange adapters:

- `hw-adapter-binance`
- `hw-adapter-bybit`
- `hw-adapter-hyperliquid`
- `hw-adapter-okx`
- `hw-adapter-bitget`
- `hw-adapter-deribit`
- `hw-adapter-databento`, which needs a key of Databento:

  ```bash
  export DATABENTO_API_KEY=...   # or --api-key-file <file>
  cargo run --release -p hw-adapter-databento -- \
    --shm-path /dev/shm/hw-in-databento.ring \
    --dataset GLBX.MDP3 --schemas mbp-10,trades --symbols ESH7,NQH7
  ```

  It has never run on a live feed. See "Databento" in `docs/05-adapters-and-ops.md`.

**How many symbols one adapter takes.** Binance has no fixed limit, but the exchange allows about 90 order books a minute, so 450 symbols take about five minutes until all are `ONLINE`. They also need about 0.5 MB/s, and Binance closes connections that take their data too slowly. Bitget takes 1600 symbols from one IP address. Hyperliquid takes 250 coins from one IP address.

**Demo markets.** `--network demo` shows the demo market of Bitget. For Bybit it shows the live market data, because the Bybit demo has no prices of its own.
