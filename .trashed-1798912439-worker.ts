import 'dotenv/config';
import crypto from 'node:crypto';
import express from 'express';
import { SolanaArbitrageDiscoveryEngine } from './server/solanaDiscoveryEngine.ts';
import { AutoExecutionEngine } from './server/autoExecutionEngine.ts';
import {
  EvmFlashEngine,
  resolveConfiguredProfitWalletAddress,
} from './server/evmFlashEngine.ts';
import { MultiChainFlashScanner } from './server/multiChainFlashScanner.ts';
import { BaseSwapScanner } from './server/baseSwapScanner.ts';
import { ContinuousMarketMonitor } from './server/continuousMonitor.ts';
import { MexcSpotEngine } from './server/mexcSpotEngine.ts';
import { MevRelayEngine } from './server/mevRelayEngine.ts';
import { mevBotOrchestrator } from './server/mevBotOrchestrator.ts';
import { mrFlashBridge, type IntegrationOpportunityInput } from './server/mrFlashBridge.ts';
import { cexExecutionEngine } from './server/cexExecutionEngine.ts';
import { sharedExecutionGuard } from './server/prioritizationEngine.ts';
import { persistentWorkerStore } from './server/persistentStore.ts';
import { rpcHealthMonitor } from './server/rpcHealthMonitor.ts';
import { logger } from './server/logger.ts';
import {
  resolveWorkerHeartbeatSecret,
  signWorkerHeartbeat,
  type WorkerHeartbeatPayload,
} from './server/workerHeartbeat.ts';
import {
  buildWorkerHeartbeatPayload,
  hydrateGuardDailyPnlFromStore,
  probeAllChainRpcs,
  wireAutonomousExecutionHandlers,
} from './server/workerRuntime.ts';

function resolveHeartbeatPostUrl(): string | null {
  const rawBase = (
    process.env.CLOUD_RUN_HEARTBEAT_URL ||
    process.env.APP_URL ||
    ''
  ).trim();
  if (!rawBase) return null;
  let parsed: URL;
  try {
    parsed = new URL(rawBase);
  } catch {
    return null;
  }
  if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') {
    return null;
  }
  const host = parsed.hostname.toLowerCase();
  const isLocalDev =
    process.env.NODE_ENV !== 'production' &&
    (host === 'localhost' || host === '127.0.0.1');
  const isBlockedPrivate =
    !isLocalDev &&
    (host === 'localhost' ||
      host === '::1' ||
      host === '[::1]' ||
      host.endsWith('.local') ||
      host.endsWith('.internal') ||
      /^127\./.test(host) ||
      /^10\./.test(host) ||
      /^192\.168\./.test(host) ||
      /^169\.254\./.test(host) ||
      /^172\.(1[6-9]|2\d|3[01])\./.test(host) ||
      /^fc00:|^fd00:|^fe80:/i.test(host));
  if (isBlockedPrivate) {
    logger.warn(
      'worker',
      'blocked_heartbeat_url',
      `Blocked private/metadata CLOUD_RUN_HEARTBEAT_URL host: ${host}`
    );
    return null;
  }
  if (!parsed.pathname.endsWith('/api/worker/heartbeat')) {
    parsed.pathname = `${parsed.pathname.replace(/\/+$/, '')}/api/worker/heartbeat`;
  }
  return parsed.toString();
}

function timingSafeBearerMatch(
  authHeader: string | undefined,
  expectedSecret: string | null
): boolean {
  if (!expectedSecret) return false;
  const raw = (authHeader || '').trim();
  const token = raw.startsWith('Bearer ') ? raw.slice(7).trim() : '';
  if (!token) return false;
  const a = Buffer.from(token, 'utf8');
  const b = Buffer.from(expectedSecret, 'utf8');
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

async function main() {
  const startedAt = Date.now();
  const workerId =
    process.env.WORKER_ID?.trim() || `flasharb-worker-${process.pid}`;
  const workerPort = Math.max(
    1024,
    Math.min(65535, Number(process.env.WORKER_PORT || 3001))
  );
  const heartbeatIntervalMs = Math.max(
    3_000,
    Number(process.env.WORKER_HEARTBEAT_INTERVAL_MS || 10_000)
  );
  const heartbeatTargetUrl = resolveHeartbeatPostUrl();
  const heartbeatSecret = resolveWorkerHeartbeatSecret();

  hydrateGuardDailyPnlFromStore();

  const solanaRpcUrl =
    process.env.SOLANA_RPC_URL || 'https://solana-rpc.publicnode.com';
  const discoveryEngine = new SolanaArbitrageDiscoveryEngine(solanaRpcUrl);
  const autoExecutionEngine = new AutoExecutionEngine(discoveryEngine);
  const evmFlashEngine = new EvmFlashEngine();
  const multiChainScanner = new MultiChainFlashScanner(evmFlashEngine);
  const baseSwapScanner = new BaseSwapScanner(evmFlashEngine);
  const continuousMonitor = new ContinuousMarketMonitor({
    discoveryEngine,
    multiChainScanner,
    baseSwapScanner,
  });
  const mexcSpotEngine = new MexcSpotEngine();
  cexExecutionEngine.attachMexcEngine(mexcSpotEngine);
  const mevRelayEngine = new MevRelayEngine();
  evmFlashEngine.setMevRelayEngine(mevRelayEngine);

  mevBotOrchestrator.bindEngines({
    mevRelayEngine,
    evmFlashEngine,
    autoExecutionEngine,
    discoveryEngine,
    getLiveSolUsdPrice: () => {
      const snap = continuousMonitor.getMarketSnapshot();
      const quotes = snap?.quotesByCoin?.SOL;
      const valid = quotes?.find(
        (q) => typeof q.price === 'number' && Number.isFinite(q.price) && q.price > 0
      );
      return valid ? valid.price : null;
    },
  });
  mrFlashBridge.bindEvmFlashEngine(evmFlashEngine);

  // Fail-safe cold start: remain disarmed unless explicitly opted in AND startup validation passes
  if (process.env.AUTO_ENABLE_SOLANA_LIVE === '1') {
    await autoExecutionEngine.resume();
  }
  await mrFlashBridge.evaluateStartupAutoExecution();
  evmFlashEngine.updateLimits({
    maxGasPriceGwei: sharedExecutionGuard.getConfig().maxGasPriceGwei,
  });

  let lastScanAt: number | null = persistentWorkerStore.getState().lastScanAt;
  let shuttingDown = false;

  discoveryEngine.startRealtimeWatchers();
  continuousMonitor.start();
  mexcSpotEngine.start();
  baseSwapScanner.start();

  rpcHealthMonitor.startPeriodicProbe(
    () => probeAllChainRpcs({ discoveryEngine, evmFlashEngine }),
    20_000
  );

  wireAutonomousExecutionHandlers({
    allowExecution: true,
    discoveryEngine,
    autoExecutionEngine,
    evmFlashEngine,
    multiChainScanner,
    continuousMonitor,
    mexcSpotEngine,
    onScanActivity: (atMs) => {
      lastScanAt = atMs;
    },
  });

  const buildPayload = (isShuttingDown = shuttingDown): WorkerHeartbeatPayload =>
    buildWorkerHeartbeatPayload({
      workerId,
      startedAt,
      lastScanAt,
      shuttingDown: isShuttingDown,
      autoExecutionEngine,
      evmFlashEngine,
      mexcSpotEngine,
    });

  const sendHeartbeatOnce = async (isShuttingDown = shuttingDown): Promise<void> => {
    if (!heartbeatTargetUrl) return;
    if (!heartbeatSecret && process.env.ALLOW_UNSIGNED_LOCAL_WORKER !== '1') {
      return;
    }
    const payload = buildPayload(isShuttingDown);
    const bodyJson = JSON.stringify(payload);
    const ts = Date.now();
    const headers: Record<string, string> = {
      'Content-Type': 'application/json',
      'User-Agent': 'FlashArb-Worker/1.0',
      'X-Worker-Timestamp': String(ts),
    };
    if (heartbeatSecret) {
      headers['X-Worker-Signature'] = signWorkerHeartbeat(
        bodyJson,
        ts,
        heartbeatSecret
      );
    }
    try {
      const res = await fetch(heartbeatTargetUrl, {
        method: 'POST',
        headers,
        body: bodyJson,
        signal: AbortSignal.timeout(5_000),
      });
      if (!res.ok) {
        logger.warn(
          'worker',
          'heartbeat_rejected',
          `Cloud Run heartbeat returned HTTP ${res.status}`
        );
      }
    } catch (err) {
      logger.warn(
        'worker',
        'heartbeat_failed',
        `Heartbeat delivery failed: ${err instanceof Error ? err.message : 'network error'}`
      );
    }
  };

  // Worker local/internal telemetry & health server (default port 3001)
  const app = express();
  app.use(express.json({ limit: '256kb' }));

  app.get('/health', (_req, res) => {
    const payload = buildPayload();
    const anyRpcConnected =
      payload.rpcStatus.totalCount === 0 ||
      payload.rpcStatus.chains.some((c) => c.connected);
    const ok = !shuttingDown && anyRpcConnected;
    res.setHeader('Cache-Control', 'no-store');
    res.status(ok ? 200 : 503).json({
      ok,
      shuttingDown,
      workerId: payload.workerId,
      uptimeSec: payload.uptimeSec,
      lastScanAt: payload.lastScanAt,
      liveTradingArmed: payload.liveTradingArmed,
      environmentMode: payload.environmentMode,
      profitWalletAddress: payload.profitWalletAddress,
      rpcHealthy: `${payload.rpcStatus.healthyCount}/${payload.rpcStatus.totalCount}`,
      stalePausedChains: payload.rpcStatus.stalePausedChains,
      counters: payload.counters,
    });
  });

  app.get('/metrics', (req, res) => {
    const payload = buildPayload();
    const fmt = String(req.query.format || '').toLowerCase();
    const accept = String(req.headers.accept || '');
    if (fmt === 'prom' || fmt === 'prometheus' || accept.includes('text/plain')) {
      const c = payload.counters;
      const lines = [
        '# HELP flasharb_opportunities_detected_total Total detected live opportunities',
        '# TYPE flasharb_opportunities_detected_total counter',
        `flasharb_opportunities_detected_total ${c.opportunitiesDetected}`,
        '# HELP flasharb_txs_simulated_total Total pre-flight transactions simulated',
        '# TYPE flasharb_txs_simulated_total counter',
        `flasharb_txs_simulated_total ${c.txsSimulated}`,
        '# HELP flasharb_txs_submitted_total Total transactions broadcast on-chain',
        '# TYPE flasharb_txs_submitted_total counter',
        `flasharb_txs_submitted_total ${c.txsSubmitted}`,
        '# HELP flasharb_txs_confirmed_total Total confirmed on-chain transactions',
        '# TYPE flasharb_txs_confirmed_total counter',
        `flasharb_txs_confirmed_total ${c.txsConfirmed}`,
        '# HELP flasharb_txs_failed_reverted_total Total reverted or timed-out transactions',
        '# TYPE flasharb_txs_failed_reverted_total counter',
        `flasharb_txs_failed_reverted_total ${c.txsFailedReverted}`,
        '# HELP flasharb_realized_pnl_usd Net realized profit after gas and flash fees',
        '# TYPE flasharb_realized_pnl_usd gauge',
        `flasharb_realized_pnl_usd ${c.realizedPnlUsd}`,
        '# HELP flasharb_gas_fees_paid_usd Total verified gas fees paid in USD',
        '# TYPE flasharb_gas_fees_paid_usd counter',
        `flasharb_gas_fees_paid_usd ${c.gasFeesPaidUsd}`,
        '# HELP flasharb_worker_uptime_seconds Worker process uptime in seconds',
        '# TYPE flasharb_worker_uptime_seconds gauge',
        `flasharb_worker_uptime_seconds ${payload.uptimeSec}`,
      ];
      res.setHeader('Content-Type', 'text/plain; version=0.0.4; charset=utf-8');
      res.send(`${lines.join('\n')}\n`);
      return;
    }
    res.setHeader('Cache-Control', 'no-store');
    res.json(payload);
  });

  app.get('/trades', (req, res) => {
    const limit = Math.max(1, Math.min(200, Number(req.query.limit) || 50));
    res.setHeader('Cache-Control', 'no-store');
    res.json({
      trades: persistentWorkerStore.getRecentTrades(limit),
      at: Date.now(),
    });
  });

  app.get('/logs', (req, res) => {
    const limit = Math.max(1, Math.min(250, Number(req.query.limit) || 100));
    res.setHeader('Cache-Control', 'no-store');
    res.json({
      logs: logger.getRecentLogs(limit),
      at: Date.now(),
    });
  });

  app.post('/emergency-stop', async (req, res) => {
    if (!timingSafeBearerMatch(req.headers.authorization, heartbeatSecret)) {
      res.status(401).json({ ok: false, error: 'Unauthorized emergency-stop request' });
      return;
    }
    const solStatus = autoExecutionEngine.revoke('WORKER EMERGENCY STOP');
    const evmStatus = evmFlashEngine.revoke();
    const mexcAuto = mexcSpotEngine.updateAutoExecConfig({ enabled: false });
    cexExecutionEngine.emergencyHaltAll();
    mevBotOrchestrator.emergencyStop('Worker Emergency Stop invoked');
    await mrFlashBridge.setAutoExecuteEnabled(false);
    logger.warn('worker', 'emergency_stop', 'Worker Emergency Stop executed via API');
    res.json({
      ok: true,
      haltedAt: Date.now(),
      solana: solStatus,
      evm: evmStatus,
      mexcAutoExec: mexcAuto,
      integration: mrFlashBridge.getStatus(),
    });
  });

  // Mr. Flash Website-Scanner Integration Bridge & Startup Auto-Execute Control
  app.get('/api/integration/status', (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.json(mrFlashBridge.getStatus());
  });

  app.post('/api/integration/opportunities', async (req, res) => {
    const auth = mrFlashBridge.verifyScannerAuthHeader(
      req.headers['x-website-scanner-key']
    );
    if (!auth.ok) {
      res.status(auth.status).json({ ok: false, error: auth.error });
      return;
    }
    try {
      const summary = await mrFlashBridge.ingestOpportunities(
        req.body as IntegrationOpportunityInput | IntegrationOpportunityInput[] | { opportunities?: IntegrationOpportunityInput[] }
      );
      res.status(202).json(summary);
    } catch (err) {
      res.status(400).json({
        ok: false,
        error: err instanceof Error ? err.message : 'Invalid integration payload',
      });
    }
  });

  app.post('/api/integration/auto-execute', async (req, res) => {
    const enabled = Boolean(req.body?.enabled);
    const out = await mrFlashBridge.setAutoExecuteEnabled(enabled);
    res.status(out.ok ? 200 : 422).json(out);
  });

  app.post('/api/cross-chain/execute', (_req, res) => {
    res.status(501).json({
      ok: false,
      error: 'Cross-chain atomic flash-loan arbitrage is not implemented and is disabled (HTTP 501).',
    });
  });

  const bindHost = process.env.WORKER_BIND_HOST?.trim() || '127.0.0.1';
  const httpServer = app.listen(workerPort, bindHost, () => {
    logger.info(
      'worker',
      'started',
      `FlashArb 24/7 Worker listening on http://${bindHost}:${workerPort}`,
      {
        workerId,
        heartbeatTargetUrl: heartbeatTargetUrl ? 'configured' : 'disabled',
        profitWalletAddress: resolveConfiguredProfitWalletAddress(),
      }
    );
  });

  void sendHeartbeatOnce(false);
  const hbTimer = setInterval(() => {
    void sendHeartbeatOnce(false);
  }, heartbeatIntervalMs);
  hbTimer.unref?.();

  const gracefulShutdown = async (sigName: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.warn('worker', 'shutdown_started', `Received ${sigName}; halting new trades cleanly...`);
    clearInterval(hbTimer);

    autoExecutionEngine.stopBackgroundLoop();
    baseSwapScanner.stop();
    continuousMonitor.stop();
    rpcHealthMonitor.stop();
    mexcSpotEngine.updateAutoExecConfig({ enabled: false });
    cexExecutionEngine.emergencyHaltAll();

    // Wait briefly (max 15s) for in-flight pending blockchain receipts to settle
    const waitDeadline = Date.now() + 15_000;
    while (Date.now() < waitDeadline) {
      const evmPending = evmFlashEngine.getCachedStatusSync().pendingCount ?? 0;
      const solPending = autoExecutionEngine.getPublicStatusSync().pendingCount ?? 0;
      if (evmPending === 0 && solPending === 0) break;
      await new Promise((r) => setTimeout(r, 500));
    }

    persistentWorkerStore.saveAll();
    await sendHeartbeatOnce(true).catch(() => {});

    httpServer.close(() => {
      logger.info('worker', 'shutdown_complete', 'Worker shut down cleanly');
      process.exit(0);
    });
    const forceTimer = setTimeout(() => process.exit(0), 2_000);
    forceTimer.unref?.();
  };

  process.on('SIGINT', () => void gracefulShutdown('SIGINT'));
  process.on('SIGTERM', () => void gracefulShutdown('SIGTERM'));
}

main().catch((err) => {
  logger.error(
    'worker',
    'fatal_error',
    err instanceof Error ? err.message : 'Worker startup failed'
  );
  process.exit(1);
});
