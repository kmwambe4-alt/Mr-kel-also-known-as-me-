# FlashArb Scout ↔ Mr.Flash Integration

This build adapts FlashArb Scout's EVM-only website scanner relay to the Mr.Flash bridge package.
It sends normalized opportunities to `POST /api/scanner/opportunities` with `Authorization: Bearer ...` and checks `GET /api/scanner/status`.

## Configure both backend environments

On the FlashArb Scout backend, set:

- `MR_FLASH_BACKEND_URL` = the base URL of the deployed Mr.Flash backend (no path suffix)
- `WEBSITE_SCANNER_SHARED_SECRET` = a random secret of at least 32 characters

On Mr.Flash, set `WEBSITE_SCANNER_API_KEY` to the **same secret value**. Keep both values server-side; do not put them in frontend variables or commit them. Use a new secret, not any RPC/API key previously posted in chat.

Mr.Flash also needs its own backend configuration: RPC URL, execution wallet private key stored only in hosting secrets, deployed flash-loan contract address, and the required chain configuration. The scanner bridge does not deploy contracts or authorize a wallet.

## What is forwarded

Only valid, same-chain EVM opportunities with a recognized Mr.Flash token pair and supported DEX protocol labels are normalized and forwarded. Solana and cross-chain opportunities are intentionally excluded from this EVM Mr.Flash adapter. Raw borrow amounts are converted using the scanner route's token decimals before sending.

Mr.Flash re-quotes the opportunity through its Paraswap execution path before submitting. This means the scanner is the opportunity trigger, but Mr.Flash's current executor does not replay the scanner's exact router calldata. The execution quote can differ, and opportunities may be rejected as stale, unsupported, below the profit floor, or not profitable after re-quoting.

## Safety defaults

Mr.Flash auto-execution is disabled until explicitly configured. Its default bridge limits include a 15-second opportunity age, 10 daily attempts, a $5 estimated profit floor, 1% slippage, and a queue of 25. Do not enable live execution until the backend status endpoint reports the scanner connection and you have tested with simulation/testnet or a deliberately small exposure.
