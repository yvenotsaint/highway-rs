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
- `hw-adapter-databento`
