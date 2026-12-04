# FlashArb Scout — 24/7 Standalone Worker & Cloud Run Architecture

## Architecture Overview

To ensure arbitrage execution runs continuously 24/7 without Cloud Run scale-to-zero interruptions or split-brain duplicate transactions:

1. **Cloud Run Web Control Center (`WORKER_MODE=website_only`)**
   - Serves the React dashboard, WalletConnect/Trust Wallet/MetaMask/Phantom UI helpers, live read-only market quotes, risk configuration UI, and `POST /api/worker/heartbeat` ingestion.
   - Never submits autonomous server-side arbitrage trades while `WORKER_MODE=website_only`.
2. **24/7 Background Execution Worker (`worker.ts` on Compute Engine VM / VPS)**
   - Runs continuously under PM2 (`ecosystem.config.cjs`) or `systemd` (`deploy/flasharb-worker.service`).
   - Polls primary + backup RPCs every 20s with automatic stale-block pause (`STALE_BLOCK_THRESHOLD_SEC=60`).
   - Enforces all risk guards (`minNetProfitUsd`, `maxConcurrentExposureUsd`, `maxGasPriceGwei`, `maxGasCostUsd`, `maxSlippagePct`, `dailyLossLimitUsd`).
   - Persists realized P&L, counters, and full trade lifecycle history atomically to `./data/worker-state.json` and `./data/trade-history.json`, plus rotating redacting logs in `./data/execution.log.jsonl`.
   - Signs and streams HMAC-SHA256 heartbeats every 10s to `${CLOUD_RUN_HEARTBEAT_URL}/api/worker/heartbeat`.

## Environment Setup Checklist

### 1. Shared Configuration (Both Cloud Run & Worker VM)
- `PROFIT_WALLET_ADDRESS="0xa9f99F599a70Aa397cC305d8AF6AFa56C4F006e5"`
- `EVM_PROFIT_WALLET="0xa9f99F599a70Aa397cC305d8AF6AFa56C4F006e5"`
- `WORKER_HEARTBEAT_SECRET="<generate 32+ random hex bytes>"` (identical on both Cloud Run and VM)

### 2. Cloud Run Service Env
```bash
WORKER_MODE="website_only"
WORKER_HEARTBEAT_STALE_MS="40000"
```

### 3. Compute Engine VM / VPS Worker Env (`.env`)
```bash
NODE_ENV="production"
WORKER_MODE="standalone_worker"
WORKER_PORT="3001"
WORKER_BIND_HOST="127.0.0.1"
CLOUD_RUN_HEARTBEAT_URL="https://YOUR-CLOUD-RUN-SERVICE.run.app/api/worker/heartbeat"

# RPCs & Flash-Loan Executor Contract Addresses
ETH_RPC_URL="https://..."
BASE_RPC_URL="https://..."
ARBITRUM_RPC_URL="https://..."
POLYGON_RPC_URL="https://..."
SOLANA_RPC_URL="https://..."
EVM_ARB_CONTRACT_BASE="0x..."
EVM_ARB_CONTRACT_ARBITRUM="0x..."

# Signing (use SIGNING_SERVICE_URL for hardware/KMS remote signing, or dedicated execution key)
SIGNING_SERVICE_URL="https://..."
SIGNING_SERVICE_TOKEN="..."

# Safety: keep 0 until contracts are deployed and execution signers hold native gas
AUTO_ENABLE_EVM_LIVE="0"
AUTO_ENABLE_SOLANA_LIVE="0"
MAX_GAS_COST_USD="25"
STALE_BLOCK_THRESHOLD_SEC="60"
```

## Running with PM2
```bash
npm install
npx pm2 start ecosystem.config.cjs
npx pm2 save
npx pm2 startup
```

## Running with systemd
```bash
sudo cp deploy/flasharb-worker.service /etc/systemd/system/flasharb-worker.service
sudo systemctl daemon-reload
sudo systemctl enable --now flasharb-worker
sudo journalctl -u flasharb-worker -f
```

## Local Health & Metrics Inspection
- `curl http://127.0.0.1:3001/health`
- `curl http://127.0.0.1:3001/metrics`
- `curl "http://127.0.0.1:3001/metrics?format=prom"`
- `curl http://127.0.0.1:3001/trades`
