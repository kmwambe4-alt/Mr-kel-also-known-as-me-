import express from 'express';
import path from 'path';
import { fileURLToPath } from 'url';
import { WebSocket, WebSocketServer } from 'ws';
import {
  AddressLookupTableAccount,
  ComputeBudgetProgram,
  Connection,
  PublicKey,
  SystemProgram,
  TransactionInstruction,
  TransactionMessage,
  VersionedTransaction,
} from '@solana/web3.js';
import {
  calculateArbitrageOutcome,
  DEFAULT_MAX_QUOTE_AGE_MS,
  DEFAULT_USDC_DECIMALS,
  DEFAULT_USDC_MINT,
  uiToRaw,
  type ExecutableSwapQuote,
} from './src/lib/profitEngine.ts';
import {
  estimateLandingProbability,
  SOLEND_FLASH_FEE_PCT,
  SOLEND_USDC_RESERVE,
  SolanaArbitrageDiscoveryEngine,
  type JupiterQuotePayload,
} from './server/solanaDiscoveryEngine.ts';
import { MultiChainFlashScanner } from './server/multiChainFlashScanner.ts';
import { AutoExecutionEngine } from './server/autoExecutionEngine.ts';
import {
  DEFAULT_PROFIT_WALLET_ADDRESS,
  EvmFlashEngine,
  resolveConfiguredProfitWalletAddress,
  validateProfitWalletAddress,
  type SupportedEvmChainId,
} from './server/evmFlashEngine.ts';
import { BaseSwapScanner } from './server/baseSwapScanner.ts';
import {
  ContinuousMarketMonitor,
  type OpportunityLifecycleStatus,
} from './server/continuousMonitor.ts';
import { LiquidityProviderRegistry } from './server/liquidityProviders.ts';
import { ConnectionManager } from './server/connectionManager.ts';
import {
  runProductionReadinessAudit,
  runProductionTestSuite,
} from './server/productionAudit.ts';
import { MexcSpotEngine } from './server/mexcSpotEngine.ts';
import { MevRelayEngine } from './server/mevRelayEngine.ts';
import {
  mevBotOrchestrator,
  type MevInfraComponentId,
  type WebsiteArbitrageOpportunityPayload,
} from './server/mevBotOrchestrator.ts';
import {
  mrFlashBridge,
  type IntegrationOpportunityInput,
} from './server/mrFlashBridge.ts';
import {
  executionEnvironmentManager,
  type ExecutionEnvironmentMode,
} from './server/environmentManager.ts';
import {
  cexExecutionEngine,
  type SupportedCexVenue,
} from './server/cexExecutionEngine.ts';
import {
  optimizeFlashLoanBorrowSize,
  sharedExecutionGuard,
} from './server/prioritizationEngine.ts';
import { arbitrageIntelligence } from './server/intelligenceAndAnalytics.ts';
import { logger } from './server/logger.ts';
import { persistentWorkerStore } from './server/persistentStore.ts';
import { rpcHealthMonitor } from './server/rpcHealthMonitor.ts';
import {
  resolveWorkerHeartbeatSecret,
  resolveWorkerMode,
  verifyWorkerHeartbeatSignature,
  workerHeartbeatRegistry,
  type WorkerHeartbeatPayload,
} from './server/workerHeartbeat.ts';
import {
  buildWorkerHeartbeatPayload,
  hydrateGuardDailyPnlFromStore,
  probeAllChainRpcs,
  wireAutonomousExecutionHandlers,
} from './server/workerRuntime.ts';
import type {
  ArbitrageStrategyType,
  CanonicalOperationalState,
  IntegrationId,
  PipelineDiagnosticsReport,
  SolanaDexOpportunity,
} from './src/types.ts';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

async function fetchJson(
  url: string,
  timeoutMs = 4500,
  init?: RequestInit
): Promise<unknown> {
  const res = await fetch(url, {
    ...init,
    headers: {
      Accept: 'application/json',
      'User-Agent': 'FlashArb-Scout/2.0',
      ...(init?.headers ?? {}),
    },
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (!res.ok) {
    const errText = await res.text().catch(() => '');
    throw new Error(`HTTP ${res.status} from ${url}: ${errText.slice(0, 140)}`);
  }
  return res.json();
}

async function postJupiterSwapInstructions(
  body: unknown,
  timeoutMs = 5500
): Promise<unknown> {
  const endpoints = [
    'https://lite-api.jup.ag/swap/v1/swap-instructions',
    'https://api.jup.ag/swap/v1/swap-instructions',
  ];
  let lastErr: Error | null = null;
  for (let i = 0; i < endpoints.length; i++) {
    try {
      return await fetchJson(endpoints[i], timeoutMs, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
    } catch (err) {
      lastErr = err instanceof Error ? err : new Error(String(err));
      if (!/HTTP (429|5\d\d)|timeout|fetch/i.test(lastErr.message)) {
        throw lastErr;
      }
      if (i < endpoints.length - 1) {
        await new Promise((r) => setTimeout(r, 120));
      }
    }
  }
  throw lastErr ?? new Error('Jupiter swap-instructions unavailable');
}

// ============================================================================
// 2. SOLANA DEX FLASH-LOAN SCANNER & ON-CHAIN EXECUTION ENGINE
// ============================================================================

const SOLANA_RPC_URL =
  process.env.SOLANA_RPC_URL || 'https://solana-rpc.publicnode.com';
const discoveryEngine = new SolanaArbitrageDiscoveryEngine(SOLANA_RPC_URL);
const autoExecutionEngine = new AutoExecutionEngine(discoveryEngine);
const evmFlashEngine = new EvmFlashEngine();
const multiChainScanner = new MultiChainFlashScanner(evmFlashEngine);
const baseSwapScanner = new BaseSwapScanner(evmFlashEngine);
const liquidityProviderRegistry = new LiquidityProviderRegistry({
  evmEngine: evmFlashEngine,
  multiChainScanner,
  baseSwapScanner,
  solanaDiscovery: discoveryEngine,
  solanaAutoExec: autoExecutionEngine,
});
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
const connectionManager = new ConnectionManager({
  evmEngine: evmFlashEngine,
  solanaDiscovery: discoveryEngine,
  liquidityRegistry: liquidityProviderRegistry,
  multiChainScanner,
  baseSwapScanner,
  solanaAutoExec: autoExecutionEngine,
  mexcEngine: mexcSpotEngine,
  continuousMonitor,
});

const USDC_MINT_STR = 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v';
const USDC_MINT = new PublicKey(USDC_MINT_STR);
const USDC_DECIMALS = 6;

const TOKEN_PROGRAM_ID = new PublicKey(
  'TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA'
);
const ASSOCIATED_TOKEN_PROGRAM_ID = new PublicKey(
  'ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL'
);
const SYSVAR_INSTRUCTIONS_PUBKEY = new PublicKey(
  'Sysvar1nstructions1111111111111111111111111'
);

// Solend Main Pool Mainnet-Beta Constants (verified against mainnet state)
const SOLEND_PROGRAM_ID = new PublicKey(
  'So1endDq2YkqhipRh3WViPa8hdiSpxWy6z3Z6tMCpAo'
);
const SOLEND_MAIN_MARKET = new PublicKey(
  '4UpD2fh7xH3VP9QQaXtsS1YY3bxzWhtfpks7FatyKvdY'
);
const SOLEND_MAIN_AUTHORITY = new PublicKey(
  'DdZR6zRFiUt4S5mg7AV1uKB2z1f1WzcNYCaTEEWPAuby'
);
const SOLEND_USDC_SUPPLY = new PublicKey(
  '8SheGtsopRUDzdiD6v6BR9a6bqZ9QwywYQY99Fp5meNf'
);
const SOLEND_USDC_FEE_RECEIVER = new PublicKey(
  '5Gdxn4yquneifE6uk9tK8X4CqHfWKjW2BvYU25hAykwP'
);

async function deriveAta(
  owner: PublicKey,
  mint: PublicKey,
  tokenProgramId: PublicKey = TOKEN_PROGRAM_ID
): Promise<PublicKey> {
  const [ata] = await PublicKey.findProgramAddress(
    [owner.toBytes(), tokenProgramId.toBytes(), mint.toBytes()],
    ASSOCIATED_TOKEN_PROGRAM_ID
  );
  return ata;
}

function createIdempotentAtaInstruction(
  payer: PublicKey,
  ata: PublicKey,
  owner: PublicKey,
  mint: PublicKey,
  tokenProgramId: PublicKey = TOKEN_PROGRAM_ID
): TransactionInstruction {
  return new TransactionInstruction({
    programId: ASSOCIATED_TOKEN_PROGRAM_ID,
    keys: [
      { pubkey: payer, isSigner: true, isWritable: true },
      { pubkey: ata, isSigner: false, isWritable: true },
      { pubkey: owner, isSigner: false, isWritable: false },
      { pubkey: mint, isSigner: false, isWritable: false },
      { pubkey: SystemProgram.programId, isSigner: false, isWritable: false },
      { pubkey: tokenProgramId, isSigner: false, isWritable: false },
    ],
    // Instruction 1 = CreateIdempotent in SPL Associated Token Account Program
    data: Buffer.from([1]),
  });
}

interface JupiterRawInstruction {
  programId: string;
  accounts: Array<{ pubkey: string; isSigner: boolean; isWritable: boolean }>;
  data: string;
}

function deserializeJupiterIx(raw: JupiterRawInstruction): TransactionInstruction {
  return new TransactionInstruction({
    programId: new PublicKey(raw.programId),
    keys: raw.accounts.map((a) => ({
      pubkey: new PublicKey(a.pubkey),
      isSigner: a.isSigner,
      isWritable: a.isWritable,
    })),
    data: Buffer.from(raw.data, 'base64'),
  });
}

function toExecutableSwapQuote(
  dexName: string,
  payload: JupiterQuotePayload,
  timestampMs: number
): ExecutableSwapQuote {
  return {
    dex: dexName,
    inputMint: payload.inputMint,
    outputMint: payload.outputMint,
    inAmountRaw: String(payload.inAmount),
    outAmountRaw: String(payload.outAmount),
    priceImpactPct: payload.priceImpactPct ?? null,
    swapUsdValue: payload.swapUsdValue ?? null,
    timestampMs,
  };
}

// ============================================================================
// 3. EXPRESS SERVER & API ROUTES
// ============================================================================

async function startServer() {
  const workerMode = resolveWorkerMode();
  const workerStartedAt = Date.now();
  let workerLastScanAt: number | null = persistentWorkerStore.getState().lastScanAt;
  hydrateGuardDailyPnlFromStore();

  const app = express();
  app.use(
    express.json({
      limit: '1mb',
      verify: (req, _res, buf) => {
        (req as express.Request & { rawBody?: string }).rawBody = buf.toString('utf8');
      },
    })
  );

  // --- CEX Endpoints (Backed by 24/7 WebSocket + REST Live Feed Monitor) ---
  const getFreshCexSnapshot = async (force = false) => {
    const liveSnap = continuousMonitor.getMarketSnapshot();
    if (!force && liveSnap && Date.now() - liveSnap.at < 3_000) {
      return liveSnap;
    }
    try {
      return await continuousMonitor.runCexPollCycle(force);
    } catch {
      if (liveSnap && Date.now() - liveSnap.at < 25_000) {
        return liveSnap;
      }
      return await continuousMonitor.runCexPollCycle(true);
    }
  };

  app.get('/api/market', async (req, res) => {
    try {
      const force = req.query.force === '1';
      const snapshot = await getFreshCexSnapshot(force);
      res.setHeader('Cache-Control', 'no-store');
      res.json(snapshot);
    } catch (err) {
      console.error('Failed to fetch CEX market snapshot:', err);
      res.status(502).json({ error: 'Market feed temporarily unavailable' });
    }
  });

  app.get('/api/quotes', async (req, res) => {
    try {
      const coin = String(req.query.coin || 'BTC').toUpperCase();
      const snapshot = await getFreshCexSnapshot(false);
      res.setHeader('Cache-Control', 'no-store');
      res.json({
        coin,
        quotes: snapshot.quotesByCoin[coin] ?? [],
        at: snapshot.at,
      });
    } catch {
      res.status(502).json({ error: 'Quotes unavailable' });
    }
  });

  app.get('/api/books', async (_req, res) => {
    try {
      const snapshot = await getFreshCexSnapshot(false);
      res.setHeader('Cache-Control', 'no-store');
      res.json({
        books: snapshot.books,
        at: snapshot.at,
      });
    } catch {
      res.status(502).json({ error: 'Order books unavailable' });
    }
  });

  // Start continuous CEX/DEX market feed & execution handlers (execution only in integrated mode; website_only is UI/API + remote worker view)
  const isExecutionHost = workerMode !== 'website_only';
  discoveryEngine.startRealtimeWatchers();
  continuousMonitor.start();
  mexcSpotEngine.start();
  if (isExecutionHost) {
    baseSwapScanner.start();
  }

  // Sync verified runtime RPC/contract/wallet state into MevBotOrchestrator once startup checks settle
  mevBotOrchestrator.syncRuntimeInfra({ solanaRpcUrl: SOLANA_RPC_URL });
  const initialInfraSyncTimer = setTimeout(() => {
    mevBotOrchestrator.syncRuntimeInfra({ solanaRpcUrl: SOLANA_RPC_URL });
  }, 4_000);
  initialInfraSyncTimer.unref?.();

  if (isExecutionHost) {
    void mrFlashBridge.evaluateStartupAutoExecution().catch(() => {});
  } else {
    void mrFlashBridge.refreshExternalBackendStatus().catch(() => {});
  }

  wireAutonomousExecutionHandlers({
    allowExecution: isExecutionHost,
    discoveryEngine,
    autoExecutionEngine,
    evmFlashEngine,
    multiChainScanner,
    continuousMonitor,
    mexcSpotEngine,
    onScanActivity: (atMs) => {
      workerLastScanAt = atMs;
    },
  });

  let integratedHeartbeatTimer: ReturnType<typeof setInterval> | null = null;
  if (workerMode === 'integrated') {
    rpcHealthMonitor.startPeriodicProbe(
      () => probeAllChainRpcs({ discoveryEngine, evmFlashEngine }),
      20_000
    );
    const publishLocalHeartbeat = () => {
      const hb = buildWorkerHeartbeatPayload({
        workerId: `integrated-${process.pid}`,
        startedAt: workerStartedAt,
        lastScanAt: workerLastScanAt,
        autoExecutionEngine,
        evmFlashEngine,
        mexcSpotEngine,
      });
      workerHeartbeatRegistry.recordHeartbeat(hb);
    };
    publishLocalHeartbeat();
    integratedHeartbeatTimer = setInterval(publishLocalHeartbeat, 5_000);
    integratedHeartbeatTimer.unref?.();
  }

  // --- Solana & EVM Real-Time Slot, Reserve & Execution Stream (SSE) ---
  app.get('/api/solana/stream', (req, res) => {
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache, no-transform');
    res.setHeader('Connection', 'keep-alive');
    res.flushHeaders?.();

    const sendEvent = (event: string, data: unknown) => {
      res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
    };

    sendEvent('ready', {
      slot: discoveryEngine.getLatestSlot(),
      reserveAvailableUsdc: discoveryEngine.getReserveAvailableUsdc(),
      autoSignerStatus: autoExecutionEngine.getPublicStatusSync(),
      evmFlashEngineStatus: evmFlashEngine.getCachedStatusSync(),
      surveillance: continuousMonitor.getSummaryCounts(),
      mexcStatus: mexcSpotEngine.getStatus(),
      mevBotStatus: mevBotOrchestrator.getPublicStatus(),
      hourlyAnalytics: arbitrageIntelligence.getPerformanceAnalytics('hourly', executionEnvironmentManager.getMode()),
      bestOpportunity: arbitrageIntelligence.getBestOpportunity(),
      alerts: arbitrageIntelligence.getAlerts(15),
      at: Date.now(),
    });

    const onSlot = (payload: { slot: number; at: number }) => {
      sendEvent('slot', payload);
    };
    const onReserve = (payload: { reserveAvailableUsdc: number; at: number }) => {
      sendEvent('reserve', payload);
    };
    const onAutoEvent = (payload: unknown) => {
      sendEvent('auto-exec', payload);
    };
    const onAutoStatus = (payload: unknown) => {
      sendEvent('auto-status', payload);
    };
    const onEvmEvent = (payload: unknown) => {
      sendEvent('evm-exec', payload);
    };
    const onEvmStatus = (payload: unknown) => {
      sendEvent('evm-status', payload);
    };
    const onSurveillance = (payload: unknown) => {
      sendEvent('surveillance', payload);
    };
    const onTransition = (payload: unknown) => {
      sendEvent('route-transition', payload);
    };
    const onConnectionUpdated = (payload: unknown) => {
      sendEvent('connection-updated', payload);
    };
    const onMexcStatus = (payload: unknown) => {
      sendEvent('mexc-status', payload);
    };
    const onMexcExecution = (payload: unknown) => {
      sendEvent('mexc-exec', payload);
    };
    const onMevStatus = (payload: unknown) => {
      sendEvent('mev-status', payload);
    };
    const onMevBotStatus = (payload: unknown) => {
      sendEvent('mev-bot-status', payload);
    };
    const onMevBotReport = (payload: unknown) => {
      sendEvent('mev-bot-report', payload);
    };
    const onIntelAlert = (payload: unknown) => {
      sendEvent('alert', payload);
    };
    const onWorkerStatus = (payload: unknown) => {
      sendEvent('worker-status', payload);
    };

    discoveryEngine.events.on('slot', onSlot);
    discoveryEngine.events.on('reserve', onReserve);
    autoExecutionEngine.events.on('event', onAutoEvent);
    autoExecutionEngine.events.on('status', onAutoStatus);
    evmFlashEngine.events.on('event', onEvmEvent);
    evmFlashEngine.events.on('status', onEvmStatus);
    continuousMonitor.events.on('surveillance', onSurveillance);
    continuousMonitor.events.on('transition', onTransition);
    connectionManager.events.on('updated', onConnectionUpdated);
    mexcSpotEngine.events.on('status', onMexcStatus);
    mexcSpotEngine.events.on('execution', onMexcExecution);
    mevRelayEngine.events.on('status', onMevStatus);
    mevBotOrchestrator.events.on('status', onMevBotStatus);
    mevBotOrchestrator.events.on('report', onMevBotReport);
    arbitrageIntelligence.events.on('alert', onIntelAlert);
    workerHeartbeatRegistry.events.on('status', onWorkerStatus);

    const heartbeat = setInterval(() => {
      res.write(`: heartbeat ${Date.now()}\n\n`);
    }, 15_000);

    req.on('close', () => {
      clearInterval(heartbeat);
      discoveryEngine.events.off('slot', onSlot);
      discoveryEngine.events.off('reserve', onReserve);
      autoExecutionEngine.events.off('event', onAutoEvent);
      autoExecutionEngine.events.off('status', onAutoStatus);
      evmFlashEngine.events.off('event', onEvmEvent);
      evmFlashEngine.events.off('status', onEvmStatus);
      continuousMonitor.events.off('surveillance', onSurveillance);
      continuousMonitor.events.off('transition', onTransition);
      connectionManager.events.off('updated', onConnectionUpdated);
      mexcSpotEngine.events.off('status', onMexcStatus);
      mexcSpotEngine.events.off('execution', onMexcExecution);
      mevRelayEngine.events.off('status', onMevStatus);
      mevBotOrchestrator.events.off('status', onMevBotStatus);
      mevBotOrchestrator.events.off('report', onMevBotReport);
      arbitrageIntelligence.events.off('alert', onIntelAlert);
      workerHeartbeatRegistry.events.off('status', onWorkerStatus);
    });
  });

  // --- Canonical Real-Time Live Operational Status & Global Emergency Stop ---
  app.get('/api/system/status', (_req, res) => {
    mevBotOrchestrator.syncRuntimeInfra({ solanaRpcUrl: SOLANA_RPC_URL });
    const solStatus = autoExecutionEngine.getPublicStatusSync();
    const evmStatus = evmFlashEngine.getCachedStatusSync();
    const mexcStatus = mexcSpotEngine.getStatus();
    const mevStatus = mevRelayEngine.getStatus();
    const cexSnap = continuousMonitor.getMarketSnapshot();
    const activeExchanges = cexSnap
      ? Object.values(cexSnap.exchangeHealth).filter(Boolean).length
      : 0;

    const envSnap = executionEnvironmentManager.getSnapshot();
    const cexAll = cexExecutionEngine.getAllStatuses();
    const guardStatus = sharedExecutionGuard.getStatus();
    const monitorSnap = continuousMonitor.getStatus({ limit: 400 });
    const connections = connectionManager.getAllPublic();

    const deployedChains = evmStatus.chains.filter((c) => c.deployedOnChain);
    const fundedChains = evmStatus.chains.filter(
      (c) => (c.signerNativeBalance ?? 0) >= 0.0005
    );
    const rawLiveArmed = Boolean(
      solStatus.liveTradingEnabled ||
        evmStatus.liveTradingEnabled ||
        (mexcStatus.autoExecConfig.enabled && mexcStatus.canTrade) ||
        cexAll.summary.armedCount > 0
    );
    const liveTradingEnabled = !envSnap.isSimulationOnly && rawLiveArmed;

    const blockers: string[] = [];
    if (envSnap.isSimulationOnly) {
      blockers.push('Execution environment set to SIMULATION DRY-RUN (real orders blocked)');
    }
    if (!solStatus.rpcConnected) {
      blockers.push(
        `Solana RPC not yet verified${discoveryEngine.getLastRpcError() ? `: ${discoveryEngine.getLastRpcError()}` : ''}`
      );
    } else if ((solStatus.signerSolBalance ?? 0) < solStatus.minRequiredSol) {
      blockers.push(
        `Solana auto-signer needs >= ${solStatus.minRequiredSol} SOL for gas (current: ${(solStatus.signerSolBalance ?? 0).toFixed(5)} SOL)`
      );
    } else if (!solStatus.authorized) {
      blockers.push('Solana Auto-Execution is currently paused/disarmed');
    }

    if (deployedChains.length === 0) {
      blockers.push('No EVM FlashLoanArbitrageExecutor contract deployed & registered yet');
    } else if (fundedChains.length === 0) {
      blockers.push('EVM auto-signer needs native gas (ETH/POL) on deployed chain');
    } else if (!evmStatus.authorized) {
      blockers.push('EVM Auto-Execution is currently paused/disarmed');
    }

    if (mexcStatus.hasCredentials && !mexcStatus.accountAuthenticated) {
      blockers.push(
        `MEXC API authentication failed${mexcStatus.lastError ? `: ${mexcStatus.lastError}` : ''}`
      );
    } else if (!mexcStatus.hasCredentials) {
      blockers.push('MEXC Spot V3 API credentials not configured');
    }

    if (guardStatus.circuitBreakerTripped && guardStatus.circuitBreakerReason) {
      blockers.push(`Risk Circuit Breaker: ${guardStatus.circuitBreakerReason}`);
    }

    let operationalState: CanonicalOperationalState = 'LIVE DATA CONNECTED';
    if (envSnap.isSimulationOnly) {
      operationalState = 'SIMULATION DRY-RUN';
    } else if (liveTradingEnabled) {
      operationalState = 'LIVE TRADING ENABLED';
    } else if (mexcStatus.hasCredentials && !mexcStatus.accountAuthenticated && mexcStatus.lastError) {
      operationalState = 'API AUTHENTICATION FAILED';
    } else if (!solStatus.rpcConnected && !evmStatus.rpcConnected && activeExchanges === 0) {
      operationalState = 'RPC DISCONNECTED';
    }

    const totalBorrowedVolumeUsd =
      (solStatus.stats.totalBorrowedVolumeUsd ?? 0) +
      (evmStatus.stats.totalBorrowedVolumeUsd ?? 0);
    const totalVolumeTradedUsd =
      (solStatus.stats.totalVolumeTradedUsd ?? 0) +
      (evmStatus.stats.totalVolumeTradedUsd ?? 0) +
      cexAll.summary.totalVolumeUsd;
    const totalFeesPaidUsd =
      (solStatus.stats.totalFeesPaidUsd ?? 0) +
      (evmStatus.stats.totalFeesPaidUsd ?? 0) +
      cexAll.summary.totalFeesPaidUsd;
    const totalGasPaidUsd =
      (solStatus.stats.totalGasPaidUsd ?? 0) +
      (evmStatus.stats.totalGasPaidUsd ?? 0);
    const realizedNetProfitUsd =
      (solStatus.stats.totalActualNetUsd ?? 0) +
      (evmStatus.stats.totalProfitUsd ?? 0);
    const realizedGrossProfitUsd =
      realizedNetProfitUsd + totalFeesPaidUsd + totalGasPaidUsd;

    const connectedVenuesCount =
      connections.filter(
        (c) =>
          (c.category === 'cex' || c.category === 'dex' || c.category === 'flash_loan') &&
          c.status === 'connected_successfully'
      ).length + activeExchanges;
    const connectedChainsCount =
      (solStatus.rpcConnected ? 1 : 0) +
      evmStatus.chains.filter((c) => c.gasPriceGwei !== null).length;
    const indexedLiquidityUsd =
      discoveryEngine.getReserveAvailableUsdc() +
      monitorSnap.routes
        .filter((r) => r.opportunityStatus === 'LIVE')
        .reduce((acc, r) => acc + Math.max(0, r.liquidityUsd || 0), 0);

    res.setHeader('Cache-Control', 'no-store');
    res.json({
      operationalState,
      liveTradingEnabled,
      profitWalletAddress: evmStatus.designatedWallet ?? resolveConfiguredProfitWalletAddress(),
      environment: envSnap,
      solana: {
        rpcConnected: solStatus.rpcConnected,
        authorized: solStatus.authorized,
        liveTradingEnabled: solStatus.liveTradingEnabled,
        signerPubkey: solStatus.signerPubkey,
        signerSolBalance: solStatus.signerSolBalance,
        minRequiredSol: solStatus.minRequiredSol,
        reserveAvailableUsdc: discoveryEngine.getReserveAvailableUsdc(),
        lastError: solStatus.lastError,
      },
      evm: {
        rpcConnected: evmStatus.rpcConnected,
        authorized: evmStatus.authorized,
        liveTradingEnabled: evmStatus.liveTradingEnabled,
        signerAddress: evmStatus.signerAddress,
        maxGasPriceGwei: evmStatus.maxGasPriceGwei,
        deployedChainsCount: deployedChains.length,
        fundedChainsCount: fundedChains.length,
        lastError: evmStatus.lastError,
      },
      mexc: {
        wsConnected: mexcStatus.wsConnected,
        restHealthy: mexcStatus.restHealthy,
        hasCredentials: mexcStatus.hasCredentials,
        accountAuthenticated: mexcStatus.accountAuthenticated,
        canTrade: mexcStatus.canTrade,
        autoExecEnabled: mexcStatus.autoExecConfig.enabled,
        lastError: mexcStatus.lastError,
      },
      cexSummary: cexAll.summary,
      guardStatus: {
        circuitBreakerTripped: guardStatus.circuitBreakerTripped,
        circuitBreakerReason: guardStatus.circuitBreakerReason,
        activeRoutes: guardStatus.activeRoutes,
        activeExposureUsd: guardStatus.activeExposureUsd,
        maxConcurrentExposureUsd: guardStatus.maxConcurrentExposureUsd,
        dailyRealizedPnlUsd: guardStatus.dailyRealizedPnlUsd,
        dailyLossLimitUsd: guardStatus.dailyLossLimitUsd,
      },
      telemetry: {
        opportunitiesDetected: monitorSnap.counts.liveCount + monitorSnap.counts.expiredCount,
        profitableOpportunitiesCount: monitorSnap.routes.filter(
          (r) => r.opportunityStatus === 'LIVE' && r.costs.executableNetUsd > 0
        ).length,
        executedTradesTotal:
          solStatus.stats.attempts + evmStatus.stats.attempts + cexAll.summary.totalOrdersPlaced,
        succeededTradesCount:
          solStatus.stats.confirmed + evmStatus.stats.confirmed + cexAll.summary.totalOrdersFilled,
        failedTradesCount:
          solStatus.stats.failed + evmStatus.stats.failed + cexAll.summary.totalOrdersFailed,
        activeFlashLoansCount:
          (solStatus.stats.activeFlashLoansCount ?? 0) +
          (evmStatus.stats.activeFlashLoansCount ?? 0),
        totalBorrowedVolumeUsd: Number(totalBorrowedVolumeUsd.toFixed(2)),
        totalVolumeTradedUsd: Number(totalVolumeTradedUsd.toFixed(2)),
        realizedGrossProfitUsd: Number(realizedGrossProfitUsd.toFixed(4)),
        totalFeesPaidUsd: Number(totalFeesPaidUsd.toFixed(4)),
        totalGasPaidUsd: Number(totalGasPaidUsd.toFixed(4)),
        realizedNetProfitUsd: Number(realizedNetProfitUsd.toFixed(4)),
        connectedVenuesCount,
        connectedChainsCount,
        indexedLiquidityUsd: Number(indexedLiquidityUsd.toFixed(2)),
        simulationRunsIsolated: envSnap.isolatedMetrics.simulationRuns,
        simulationEstimatedProfitIsolatedUsd: Number(
          envSnap.isolatedMetrics.simulationEstimatedProfitUsd.toFixed(4)
        ),
      },
      operationalLifecycle: {
        simulationRunsIsolated: envSnap.isolatedMetrics.simulationRuns,
        paperTradingDisabled: true as const,
        liveMonitoringRoutes: monitorSnap.counts.liveCount,
        liveExecutionArmed: liveTradingEnabled,
        confirmedOnChainTrades:
          solStatus.stats.confirmed + evmStatus.stats.confirmed + cexAll.summary.totalOrdersFilled,
        confirmedRealizedProfitUsd: Number(realizedNetProfitUsd.toFixed(4)),
      },
      hourlyAnalytics: arbitrageIntelligence.getPerformanceAnalytics('hourly', envSnap.mode),
      dailyAnalytics: arbitrageIntelligence.getPerformanceAnalytics('daily', envSnap.mode),
      weeklyAnalytics: arbitrageIntelligence.getPerformanceAnalytics('weekly', envSnap.mode),
      bestOpportunity: arbitrageIntelligence.getBestOpportunity(),
      alerts: arbitrageIntelligence.getAlerts(20),
      riskConfig: sharedExecutionGuard.getConfig(),
      mev: mevStatus,
      mevBot: mevBotOrchestrator.getPublicStatus(),
      integration: mrFlashBridge.getStatus(),
      workerStatus: workerHeartbeatRegistry.getStatusSnapshot(),
      rpcHealth: rpcHealthMonitor.getSummary(),
      persistentCounters:
        workerMode === 'website_only' &&
        workerHeartbeatRegistry.getStatusSnapshot().online &&
        workerHeartbeatRegistry.getStatusSnapshot().payload
          ? workerHeartbeatRegistry.getStatusSnapshot().payload!.counters
          : persistentWorkerStore.getState().counters,
      recentTrades:
        workerMode === 'website_only' &&
        workerHeartbeatRegistry.getStatusSnapshot().online &&
        workerHeartbeatRegistry.getStatusSnapshot().payload
          ? workerHeartbeatRegistry.getStatusSnapshot().payload!.recentTrades
          : persistentWorkerStore.getRecentTrades(25),
      blockers,
      at: Date.now(),
    });
  });

  app.post('/api/worker/heartbeat', (req, res) => {
    const rawBody =
      (req as express.Request & { rawBody?: string }).rawBody ??
      JSON.stringify(req.body ?? {});
    const verified = verifyWorkerHeartbeatSignature({
      bodyJson: rawBody,
      timestampHeader: req.header('X-Worker-Timestamp'),
      signatureHeader: req.header('X-Worker-Signature'),
      secret: resolveWorkerHeartbeatSecret(),
    });
    if (!verified.ok) {
      res.status(401).json({ ok: false, error: verified.reason || 'Invalid worker heartbeat signature' });
      return;
    }
    const payload = req.body as WorkerHeartbeatPayload;
    if (!payload || typeof payload.workerId !== 'string' || typeof payload.sentAt !== 'number') {
      res.status(400).json({ ok: false, error: 'Invalid worker heartbeat payload' });
      return;
    }
    const snap = workerHeartbeatRegistry.recordHeartbeat(payload);
    res.json({
      ok: true,
      receivedAt: snap.lastHeartbeatAt,
      statusLabel: snap.statusLabel,
    });
  });

  app.get('/api/worker/status', (_req, res) => {
    const status = workerHeartbeatRegistry.getStatusSnapshot();
    res.setHeader('Cache-Control', 'no-store');
    res.json({
      ...status,
      rpcHealth: rpcHealthMonitor.getSummary(),
      persistentState: persistentWorkerStore.getState(),
      recentTrades:
        workerMode === 'website_only' && status.online && status.payload
          ? status.payload.recentTrades
          : persistentWorkerStore.getRecentTrades(50),
      recentLogs: logger.getRecentLogs(60),
      at: Date.now(),
    });
  });

  app.post('/api/emergency-stop', async (_req, res) => {
    const solStatus = autoExecutionEngine.revoke('EMERGENCY STOP');
    const evmStatus = evmFlashEngine.revoke();
    const mexcAuto = mexcSpotEngine.updateAutoExecConfig({ enabled: false });
    cexExecutionEngine.emergencyHaltAll();
    const mevBotStatus = mevBotOrchestrator.emergencyStop('Global Emergency Stop activated by user');
    const integrationOut = await mrFlashBridge.setAutoExecuteEnabled(false);
    res.json({
      ok: true,
      haltedAt: Date.now(),
      solana: solStatus,
      evm: evmStatus,
      mexcAutoExec: mexcAuto,
      mevBot: mevBotStatus,
      integration: integrationOut.status,
    });
  });

  // --- Execution Environment Separation (Mainnet / Testnet / Simulation) & Risk Guard ---
  app.get('/api/environment', (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.json(executionEnvironmentManager.getSnapshot());
  });

  app.post('/api/environment/mode', (req, res) => {
    const mode = String(req.body?.mode || '').trim().toLowerCase() as ExecutionEnvironmentMode;
    if (mode !== 'mainnet' && mode !== 'testnet' && mode !== 'simulation') {
      res.status(400).json({ error: 'Invalid mode: must be mainnet, testnet, or simulation' });
      return;
    }
    const snapshot = executionEnvironmentManager.setMode(mode);
    res.json(snapshot);
  });

  app.post('/api/environment/reset-metrics', (_req, res) => {
    res.json(executionEnvironmentManager.resetIsolatedMetrics());
  });

  app.get('/api/guard/status', (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.json(sharedExecutionGuard.getStatus());
  });

  app.post('/api/guard/reset', (_req, res) => {
    sharedExecutionGuard.resetCircuitBreaker();
    res.json(sharedExecutionGuard.getStatus());
  });

  // --- Empirical Intelligence, Hourly/Daily/Weekly Performance Analytics, Risk Config & Borrow Optimizer ---
  app.get('/api/analytics/performance', (req, res) => {
    const modeParam = String(req.query.mode || '').trim().toLowerCase();
    const envMode: ExecutionEnvironmentMode =
      modeParam === 'mainnet' || modeParam === 'testnet' || modeParam === 'simulation'
        ? modeParam
        : executionEnvironmentManager.getMode();
    res.setHeader('Cache-Control', 'no-store');
    res.json(arbitrageIntelligence.getFullAnalyticsReport(envMode));
  });

  app.get('/api/alerts', (req, res) => {
    const limit = Math.max(1, Math.min(120, Number(req.query.limit) || 30));
    res.setHeader('Cache-Control', 'no-store');
    res.json({
      alerts: arbitrageIntelligence.getAlerts(limit),
      at: Date.now(),
    });
  });

  app.get('/api/risk/config', (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.json({
      config: sharedExecutionGuard.getConfig(),
      guardStatus: sharedExecutionGuard.getStatus(),
      at: Date.now(),
    });
  });

  app.post('/api/risk/config', (req, res) => {
    try {
      const body = (req.body ?? {}) as {
        maxConcurrentExposureUsd?: number;
        maxConcurrentTransactions?: number;
        dailyLossLimitUsd?: number;
        maxPriceImpactPct?: number;
        maxSlippagePct?: number;
        minNetProfitUsd?: number;
        maxGasPriceGwei?: number;
        maxGasCostUsd?: number;
        approvedTokens?: string[] | string;
        approvedNetworks?: string[] | string;
        priorityMicroLamports?: number;
        maxPerHour?: number;
      };

      const parseList = (raw: string[] | string | undefined): string[] | undefined => {
        if (raw === undefined) return undefined;
        if (Array.isArray(raw)) return raw.map((x) => String(x).trim()).filter(Boolean);
        return String(raw)
          .split(',')
          .map((x) => x.trim())
          .filter(Boolean);
      };

      sharedExecutionGuard.updateConfig({
        maxConcurrentExposureUsd:
          body.maxConcurrentExposureUsd !== undefined
            ? Number(body.maxConcurrentExposureUsd)
            : undefined,
        maxConcurrentTransactions:
          body.maxConcurrentTransactions !== undefined
            ? Number(body.maxConcurrentTransactions)
            : undefined,
        dailyLossLimitUsd:
          body.dailyLossLimitUsd !== undefined ? Number(body.dailyLossLimitUsd) : undefined,
        maxPriceImpactPct:
          body.maxPriceImpactPct !== undefined ? Number(body.maxPriceImpactPct) : undefined,
        maxSlippagePct:
          body.maxSlippagePct !== undefined ? Number(body.maxSlippagePct) : undefined,
        minNetProfitUsd:
          body.minNetProfitUsd !== undefined ? Number(body.minNetProfitUsd) : undefined,
        maxGasPriceGwei:
          body.maxGasPriceGwei !== undefined ? Number(body.maxGasPriceGwei) : undefined,
        maxGasCostUsd:
          body.maxGasCostUsd !== undefined ? Number(body.maxGasCostUsd) : undefined,
        approvedTokens: parseList(body.approvedTokens),
        approvedNetworks: parseList(body.approvedNetworks),
      });

      const cfg = sharedExecutionGuard.getConfig();
      autoExecutionEngine.updateLimits({
        maxNotionalUsd: cfg.maxConcurrentExposureUsd,
        minNetUsd: cfg.minNetProfitUsd,
        slipBufferPct: cfg.maxSlippagePct,
        maxPriceImpactPct: cfg.maxPriceImpactPct,
        dailyLossLimitUsd: cfg.dailyLossLimitUsd,
        priorityMicroLamports:
          body.priorityMicroLamports !== undefined ? Number(body.priorityMicroLamports) : undefined,
        maxPerHour: body.maxPerHour !== undefined ? Number(body.maxPerHour) : undefined,
      });
      evmFlashEngine.updateLimits({ maxGasPriceGwei: cfg.maxGasPriceGwei });

      res.setHeader('Cache-Control', 'no-store');
      res.json({
        config: sharedExecutionGuard.getConfig(),
        guardStatus: sharedExecutionGuard.getStatus(),
        mevBotStatus: mevBotOrchestrator.getPublicStatus(),
        at: Date.now(),
      });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Invalid risk configuration',
      });
    }
  });

  app.post('/api/calculator/optimize', (req, res) => {
    try {
      const b = (req.body ?? {}) as {
        minBorrowUsd?: number;
        maxBorrowUsd?: number;
        poolReserveUsd?: number;
        availableLiquidityUsd?: number;
        rawSpreadBps?: number;
        spreadPct?: number;
        buyPriceUsd?: number;
        sellPriceUsd?: number;
        flashLoanFeeBps?: number;
        flashFeePct?: number;
        dexFeeBps?: number;
        swapFeePct?: number;
        gasCostUsd?: number;
        bridgeFeeUsd?: number;
        maxPriceImpactPct?: number;
        minProfitTargetUsd?: number;
        symbol?: string;
        network?: string;
      };

      const rawSpreadBps =
        b.rawSpreadBps !== undefined
          ? Number(b.rawSpreadBps)
          : b.buyPriceUsd && b.sellPriceUsd && Number(b.buyPriceUsd) > 0
            ? ((Number(b.sellPriceUsd) - Number(b.buyPriceUsd)) / Number(b.buyPriceUsd)) * 10_000
            : Number(b.spreadPct ?? 0) * 100;

      const flashLoanFeeBps =
        b.flashLoanFeeBps !== undefined
          ? Number(b.flashLoanFeeBps)
          : Number(b.flashFeePct ?? 0.05) * 100;
      const dexFeeBps =
        b.dexFeeBps !== undefined
          ? Number(b.dexFeeBps)
          : Number(b.swapFeePct ?? 0.2) * 100;

      const prior =
        b.symbol || b.network
          ? arbitrageIntelligence.getLearningPrior({
              tokenSymbol: b.symbol,
              network: b.network,
            })
          : null;

      const solution = optimizeFlashLoanBorrowSize({
        minBorrowUsd: Math.max(10, Number(b.minBorrowUsd) || 50),
        maxBorrowUsd: Math.max(50, Math.min(500_000, Number(b.maxBorrowUsd) || 50_000)),
        poolReserveUsd: Math.max(100, Number(b.poolReserveUsd) || 2_000_000),
        availableLiquidityUsd: Math.max(100, Number(b.availableLiquidityUsd) || 250_000),
        rawSpreadBps: Number.isFinite(rawSpreadBps) ? rawSpreadBps : 0,
        flashLoanFeeBps: Math.max(0, flashLoanFeeBps),
        dexFeeBps: Math.max(0, dexFeeBps),
        gasCostUsd: Math.max(0, Number(b.gasCostUsd) || 0.5),
        bridgeFeeUsd: Math.max(0, Number(b.bridgeFeeUsd) || 0),
        historicalSlippageDriftBps: prior?.slippageDriftBps ?? 0,
        maxPriceImpactPct: Number(b.maxPriceImpactPct) || sharedExecutionGuard.getConfig().maxPriceImpactPct,
        minProfitTargetUsd: Number(b.minProfitTargetUsd) || 0.01,
      });

      res.setHeader('Cache-Control', 'no-store');
      res.json({
        solution,
        learningPrior: prior,
        at: Date.now(),
      });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to optimize borrow amount',
      });
    }
  });

  // --- Unified Centralized Exchange (CEX) Execution Engine (MEXC / Binance / OKX / Bybit) ---
  app.get('/api/cex/status', (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.json(cexExecutionEngine.getAllStatuses());
  });

  app.post('/api/cex/configure', (req, res) => {
    try {
      const venue = String(req.body?.venue || '').trim().toLowerCase();
      if (venue !== 'binance' && venue !== 'okx' && venue !== 'bybit' && venue !== 'mexc') {
        res.status(400).json({ error: 'Unsupported CEX venue (must be mexc, binance, okx, or bybit)' });
        return;
      }
      const { apiKey, secretKey, passphrase, ipRestrictionNote, permissionsSummary } = req.body as {
        apiKey?: string;
        secretKey?: string;
        passphrase?: string;
        ipRestrictionNote?: string;
        permissionsSummary?: string;
      };
      const netName =
        venue === 'mexc'
          ? 'MEXC Spot V3'
          : venue === 'binance'
            ? 'Binance Spot V3'
            : venue === 'okx'
              ? 'OKX Spot V5'
              : 'Bybit Spot V5';
      const connection = connectionManager.saveConnection(venue as IntegrationId, {
        selectedNetwork: netName,
        apiKey,
        secretKey,
        passphrase,
        ipRestrictionNote,
        permissionsSummary,
      });
      res.json({ connection, cexStatus: cexExecutionEngine.getAllStatuses() });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to save CEX configuration',
      });
    }
  });

  app.post('/api/cex/test', async (req, res) => {
    try {
      const venue = String(req.body?.venue || '').trim().toLowerCase();
      if (venue !== 'binance' && venue !== 'okx' && venue !== 'bybit' && venue !== 'mexc') {
        res.status(400).json({ error: 'Unsupported CEX venue' });
        return;
      }
      const result = await connectionManager.testConnection(venue as IntegrationId);
      res.json({
        ...result,
        cexStatus: cexExecutionEngine.getAllStatuses(),
      });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'CEX connection test failed',
      });
    }
  });

  app.post('/api/cex/arm', (req, res) => {
    const venue = String(req.body?.venue || '').trim().toLowerCase() as SupportedCexVenue;
    const armed = Boolean(req.body?.armed);
    if (venue !== 'binance' && venue !== 'okx' && venue !== 'bybit' && venue !== 'mexc') {
      res.status(400).json({ error: 'Unsupported CEX venue' });
      return;
    }
    const result = cexExecutionEngine.setVenueLiveTradingArmed(venue, armed);
    if (!result.ok) {
      res.status(400).json({ error: result.error });
      return;
    }
    res.json({ ok: true, cexStatus: cexExecutionEngine.getAllStatuses() });
  });

  app.get('/api/cex/depth', async (req, res) => {
    try {
      const venue = String(req.query.venue || 'binance').trim().toLowerCase() as SupportedCexVenue;
      if (venue !== 'binance' && venue !== 'okx' && venue !== 'bybit' && venue !== 'mexc') {
        res.status(400).json({ error: 'Unsupported CEX venue' });
        return;
      }
      const symbol = String(req.query.symbol || 'BTCUSDT');
      const side = String(req.query.side || 'BUY').toUpperCase() === 'SELL' ? 'SELL' : 'BUY';
      const sizeUsd = Math.max(10, Math.min(250_000, Number(req.query.sizeUsd) || 1000));
      const walk = await cexExecutionEngine.fetchOrderBookWalk(venue, symbol, side, sizeUsd);
      res.setHeader('Cache-Control', 'no-store');
      res.json(walk);
    } catch (err) {
      res.status(502).json({
        error: err instanceof Error ? err.message : 'Orderbook depth unavailable',
      });
    }
  });

  app.post('/api/cex/order', async (req, res) => {
    try {
      const { venue, symbol, side, type = 'LIMIT', quantity, price } = req.body as {
        venue?: SupportedCexVenue;
        symbol?: string;
        side?: 'BUY' | 'SELL';
        type?: 'LIMIT' | 'MARKET' | 'IOC';
        quantity?: number;
        price?: number;
      };
      if (
        !venue ||
        (venue !== 'binance' && venue !== 'okx' && venue !== 'bybit' && venue !== 'mexc')
      ) {
        res.status(400).json({ error: 'Invalid or unsupported CEX venue' });
        return;
      }
      if (!symbol || (side !== 'BUY' && side !== 'SELL') || !quantity || Number(quantity) <= 0) {
        res.status(400).json({ error: 'Missing valid symbol, side, or quantity' });
        return;
      }
      const order = await cexExecutionEngine.placeSpotOrder({
        venue,
        symbol,
        side,
        type,
        quantity: Number(quantity),
        price: price !== undefined ? Number(price) : undefined,
      });
      res.json({ order, cexStatus: cexExecutionEngine.getAllStatuses() });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'CEX spot order failed',
      });
    }
  });

  app.delete('/api/cex/order', async (req, res) => {
    try {
      const venue = String(req.query.venue || req.body?.venue || '').trim().toLowerCase() as SupportedCexVenue;
      const symbol = String(req.query.symbol || req.body?.symbol || '').trim();
      const orderId = String(req.query.orderId || req.body?.orderId || '').trim();
      if (
        (venue !== 'binance' && venue !== 'okx' && venue !== 'bybit' && venue !== 'mexc') ||
        !symbol ||
        !orderId
      ) {
        res.status(400).json({ error: 'Missing valid venue, symbol, or orderId' });
        return;
      }
      const result = await cexExecutionEngine.cancelOrder(venue, symbol, orderId);
      res.json(result);
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to cancel CEX order',
      });
    }
  });

  app.post('/api/cex/arbitrage', async (req, res) => {
    try {
      const { symbol, buyVenue, sellVenue, notionalUsd = 500, minNetProfitUsd = 1 } = req.body as {
        symbol?: string;
        buyVenue?: SupportedCexVenue;
        sellVenue?: SupportedCexVenue;
        notionalUsd?: number;
        minNetProfitUsd?: number;
      };
      if (!symbol || !buyVenue || !sellVenue) {
        res.status(400).json({ error: 'Missing symbol, buyVenue, or sellVenue' });
        return;
      }
      const result = await cexExecutionEngine.executePreFundedCrossCexArbitrage({
        symbol,
        buyVenue,
        sellVenue,
        notionalUsd: Math.max(10, Math.min(100_000, Number(notionalUsd) || 500)),
        minNetProfitUsd: Math.max(0.01, Number(minNetProfitUsd) || 1),
      });
      res.json(result);
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Cross-CEX execution failed',
      });
    }
  });

  // --- Flashbots Relay & MEV-Share Endpoints ---
  app.get('/api/mev/status', (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.json(mevRelayEngine.getStatus());
  });

  app.post('/api/mev/test', async (_req, res) => {
    try {
      const status = await mevRelayEngine.testRelayConnectivity();
      res.json(status);
    } catch (err) {
      res.status(502).json({
        error: err instanceof Error ? err.message : 'MEV relay check failed',
        status: mevRelayEngine.getStatus(),
      });
    }
  });

  app.post('/api/mev/simulate-bundle', async (req, res) => {
    try {
      const { signedTransactions, blockNumber, stateBlockNumber } = req.body as {
        signedTransactions?: string[];
        blockNumber?: number;
        stateBlockNumber?: number | 'latest';
      };
      if (!Array.isArray(signedTransactions) || signedTransactions.length === 0) {
        res.status(400).json({ error: 'Missing signedTransactions array for eth_callBundle' });
        return;
      }
      const result = await mevRelayEngine.simulateBundle({
        signedTransactions,
        blockNumber,
        stateBlockNumber,
      });
      res.json({ result, status: mevRelayEngine.getStatus() });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Flashbots eth_callBundle failed',
        status: mevRelayEngine.getStatus(),
      });
    }
  });

  app.post('/api/mev/submit-bundle', async (req, res) => {
    try {
      const { signedTransactions, targetBlockNumber, minTimestamp, maxTimestamp } = req.body as {
        signedTransactions?: string[];
        targetBlockNumber?: number;
        minTimestamp?: number;
        maxTimestamp?: number;
      };
      if (!Array.isArray(signedTransactions) || signedTransactions.length === 0 || !targetBlockNumber) {
        res.status(400).json({ error: 'Missing signedTransactions array or targetBlockNumber' });
        return;
      }
      const submission = await mevRelayEngine.sendFlashbotsBundle({
        signedTransactions,
        targetBlockNumber: Number(targetBlockNumber),
        minTimestamp,
        maxTimestamp,
      });
      res.status(202).json({
        ok: true,
        ...submission,
        relayStatus: mevRelayEngine.getStatus(),
      });
    } catch (err) {
      res.status(400).json({
        ok: false,
        error: err instanceof Error ? err.message : 'Flashbots bundle submission failed',
        relayStatus: mevRelayEngine.getStatus(),
      });
    }
  });

  // --- Mr. Flash Website-Scanner Integration Bridge & Startup Validation ---
  app.get('/api/integration/status', async (_req, res) => {
    await mrFlashBridge.refreshExternalBackendStatus().catch(() => null);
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
        req.body as
          | IntegrationOpportunityInput
          | IntegrationOpportunityInput[]
          | { opportunities?: IntegrationOpportunityInput[] }
      );
      res.status(202).json(summary);
    } catch (err) {
      res.status(400).json({
        ok: false,
        error: err instanceof Error ? err.message : 'Invalid integration opportunities payload',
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

  // --- Manual MEV Bot Integration & Website-Only Opportunity Execution Control ---
  app.get('/api/mev-bot/status', (_req, res) => {
    mevBotOrchestrator.syncRuntimeInfra({ solanaRpcUrl: SOLANA_RPC_URL });
    res.setHeader('Cache-Control', 'no-store');
    res.json(mevBotOrchestrator.getPublicStatus());
  });

  app.post('/api/mev-bot/component/:id', (req, res) => {
    try {
      const id = String(req.params.id || '') as MevInfraComponentId;
      const body = (req.body ?? {}) as {
        endpointOrAddress?: string;
        secondaryValue?: string;
        secretValue?: string;
        jitoTipLamports?: number;
        clearSecret?: boolean;
      };
      const component = mevBotOrchestrator.configureComponent(id, body);
      res.json({ ok: true, component, status: mevBotOrchestrator.getPublicStatus() });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Failed to configure MEV infrastructure component',
      });
    }
  });

  app.post('/api/mev-bot/component/:id/test', async (req, res) => {
    try {
      const id = String(req.params.id || '') as MevInfraComponentId;
      const component = await mevBotOrchestrator.testComponentConnection(id);
      res.json({
        ok: component.status === 'connected',
        component,
        status: mevBotOrchestrator.getPublicStatus(),
      });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Failed to test MEV infrastructure component',
      });
    }
  });

  app.post('/api/mev-bot/component/:id/disconnect', (req, res) => {
    try {
      const id = String(req.params.id || '') as MevInfraComponentId;
      const component = mevBotOrchestrator.disconnectComponent(id);
      res.json({ ok: true, component, status: mevBotOrchestrator.getPublicStatus() });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Failed to disconnect component',
      });
    }
  });

  app.post('/api/mev-bot/connect', async (_req, res) => {
    try {
      const status = await mevBotOrchestrator.connectBot();
      res.json({ ok: true, status });
    } catch (err) {
      res.status(400).json({
        ok: false,
        error: err instanceof Error ? err.message : 'Cannot connect MEV bot',
        status: mevBotOrchestrator.getPublicStatus(),
      });
    }
  });

  app.post('/api/mev-bot/disconnect', (_req, res) => {
    const status = mevBotOrchestrator.disconnectBot();
    res.json({ ok: true, status });
  });

  app.post('/api/mev-bot/auto-exec', async (req, res) => {
    try {
      const enabled = Boolean(req.body?.enabled);
      mevBotOrchestrator.syncRuntimeInfra({ solanaRpcUrl: SOLANA_RPC_URL });
      if (!enabled) {
        await mrFlashBridge.setAutoExecuteEnabled(false);
        const status = mevBotOrchestrator.setAutoExecution(false);
        res.json({ ok: true, status, integration: mrFlashBridge.getStatus() });
        return;
      }
      const bridgeCheck = await mrFlashBridge.setAutoExecuteEnabled(true);
      if (!bridgeCheck.ok) {
        mevBotOrchestrator.syncIntegrationArmState(false);
        res.status(422).json({
          ok: false,
          error: bridgeCheck.error || 'MEV auto-execution prerequisite validation failed.',
          reasons: bridgeCheck.reasons ?? [],
          status: mevBotOrchestrator.getPublicStatus(),
          integration: bridgeCheck.status,
        });
        return;
      }
      if (!mevBotOrchestrator.getPublicStatus().botConnected) {
        await mevBotOrchestrator.connectBot();
      }
      const status = mevBotOrchestrator.setAutoExecution(true);
      res.json({ ok: true, status, integration: bridgeCheck.status });
    } catch (err) {
      res.status(400).json({
        ok: false,
        error: err instanceof Error ? err.message : 'Cannot toggle MEV bot automatic execution',
        status: mevBotOrchestrator.getPublicStatus(),
        integration: mrFlashBridge.getStatus(),
      });
    }
  });

  app.post('/api/mev-bot/pause', async (req, res) => {
    const paused = Boolean(req.body?.paused);
    if (paused) {
      await mrFlashBridge.setAutoExecuteEnabled(false);
    }
    const status = mevBotOrchestrator.pauseAllTransactions(paused);
    res.json({ ok: true, status, integration: mrFlashBridge.getStatus() });
  });

  app.post('/api/mev-bot/emergency-stop', async (req, res) => {
    const reason = typeof req.body?.reason === 'string' && req.body.reason.trim()
      ? req.body.reason.trim()
      : 'MEV Bot Emergency Stop triggered by user';
    await mrFlashBridge.setAutoExecuteEnabled(false);
    const status = mevBotOrchestrator.emergencyStop(reason);
    res.json({ ok: true, status, integration: mrFlashBridge.getStatus() });
  });

  app.post('/api/mev-bot/verify-opportunity', (req, res) => {
    const payload = req.body as WebsiteArbitrageOpportunityPayload;
    const expectedWallet = typeof req.body?.expectedWallet === 'string' ? req.body.expectedWallet : undefined;
    const check = mevBotOrchestrator.validateOpportunityPayload(payload, { expectedWallet });
    if (!check.ok) {
      res.status(403).json({
        ok: false,
        code: check.code,
        reason: check.reason,
        status: mevBotOrchestrator.getPublicStatus(),
      });
      return;
    }
    res.json({
      ok: true,
      opportunityId: payload.opportunityId,
      sourceSystem: payload.sourceSystem,
    });
  });

  app.post('/api/mev-bot/verify-wallet-match', (req, res) => {
    const rawAddr = req.body?.address ?? req.body?.connectedWallet;
    const candidateAddress = typeof rawAddr === 'string' ? rawAddr.trim() : undefined;
    const result = mevBotOrchestrator.verifyWalletMatch(candidateAddress);
    if (!result.matched) {
      res.status(403).json({
        ok: false,
        ...result,
        status: mevBotOrchestrator.getPublicStatus(),
      });
      return;
    }
    res.json({
      ok: true,
      ...result,
      status: mevBotOrchestrator.getPublicStatus(),
    });
  });

  app.post('/api/mev-bot/sync-connected-wallet', async (req, res) => {
    try {
      const body = (req.body ?? {}) as {
        providerName?: string;
        address?: string | null;
        network?: string;
        chainId?: string | number | null;
        forceRebindConfiguredWallet?: boolean;
      };
      const status = mevBotOrchestrator.syncConnectedWalletSession({
        providerName: body.providerName || 'Trust Wallet',
        address: body.address ?? null,
        network: body.network,
        chainId: body.chainId,
        forceRebindConfiguredWallet: Boolean(body.forceRebindConfiguredWallet),
      });
      if (body.forceRebindConfiguredWallet && body.address) {
        await mevBotOrchestrator.testComponentConnection('wallet_address').catch(() => {});
      }
      res.json({ ok: true, status: mevBotOrchestrator.getPublicStatus() ?? status });
    } catch (err) {
      res.status(400).json({
        ok: false,
        error: err instanceof Error ? err.message : 'Unable to sync connected wallet',
      });
    }
  });

  app.get('/api/profit-wallet', (_req, res) => {
    const evmDiag = evmFlashEngine.getDiagnostics();
    const botStatus = mevBotOrchestrator.getPublicStatus();
    const resolved =
      evmDiag.designatedWallet || botStatus.profitWalletAddress || resolveConfiguredProfitWalletAddress();
    res.setHeader('Cache-Control', 'no-store');
    res.json({
      ok: true,
      profitWalletAddress: resolved,
      defaultAddress: DEFAULT_PROFIT_WALLET_ADDRESS,
      valid: true,
      mevBotWalletAddress: botStatus.walletAddress,
      evmDesignatedWallet: evmDiag.designatedWallet,
    });
  });

  app.post('/api/profit-wallet', async (req, res) => {
    try {
      const raw =
        (req.body as { address?: string; profitWalletAddress?: string } | undefined)?.address ??
        (req.body as { address?: string; profitWalletAddress?: string } | undefined)?.profitWalletAddress;
      const clean = validateProfitWalletAddress(raw);
      const evmStatus = evmFlashEngine.setProfitWalletOnly(clean);
      mevBotOrchestrator.configureComponent('wallet_address', { endpointOrAddress: clean });
      await mevBotOrchestrator.testComponentConnection('wallet_address');
      const mevBotStatus = mevBotOrchestrator.getPublicStatus();
      res.json({
        ok: true,
        profitWalletAddress: clean,
        evmStatus,
        mevBotStatus,
      });
    } catch (err) {
      res.status(400).json({
        ok: false,
        error: err instanceof Error ? err.message : 'Invalid profit wallet address',
      });
    }
  });

  // --- 24/7 Continuous Arbitrage Monitoring Status & Lifecycle Registry ---
  app.get('/api/monitoring/status', (req, res) => {
    const statusParam = String(req.query.status || '').toUpperCase();
    const venueParam = String(req.query.venue || '');
    const strategyParam = String(req.query.strategy || '');
    const validStatuses = new Set(['LIVE', 'EXPIRED', 'SEARCHING', 'STALE']);
    const validVenues = new Set(['CEX', 'Solana', 'EVM']);
    const validStrategies = new Set<ArbitrageStrategyType>([
      'Cross-Exchange',
      'DEX-to-DEX',
      'CEX-to-DEX',
      'Triangular',
      'Multi-Hop',
      'Stablecoin',
      'Cross-Chain',
    ]);
    const payload = continuousMonitor.getStatus({
      statusFilter: validStatuses.has(statusParam)
        ? (statusParam as OpportunityLifecycleStatus)
        : undefined,
      venueFilter: validVenues.has(venueParam)
        ? (venueParam as 'CEX' | 'Solana' | 'EVM')
        : undefined,
      strategyFilter: validStrategies.has(strategyParam as ArbitrageStrategyType)
        ? (strategyParam as ArbitrageStrategyType)
        : undefined,
      limit: Number(req.query.limit) || 1000,
    });
    res.setHeader('Cache-Control', 'no-store');
    res.json(payload);
  });

  // --- Full Execution Pipeline Diagnostics (Read-Only, Zero Private Key Exposure) ---
  app.get('/api/diagnostics/pipeline', async (req, res) => {
    try {
      const refresh = req.query.refresh === '1';
      if (refresh) {
        await Promise.race([
          Promise.allSettled([
            autoExecutionEngine.getPublicStatus(true),
            evmFlashEngine.getStatus(),
            liquidityProviderRegistry.inspectAllProviders({ force: true }),
          ]),
          new Promise<void>((resolve) => {
            const timer = setTimeout(resolve, 6_500);
            timer.unref?.();
          }),
        ]);
      }

      const envSnap = executionEnvironmentManager.getSnapshot();
      const solDiscoveryDiag = discoveryEngine.getDiagnostics();
      const multiChainDiag = multiChainScanner.getDiagnostics();
      const monitorDiag = continuousMonitor.getDexDiagnostics();
      const solAutoDiag = autoExecutionEngine.getDiagnostics();
      const evmDiag = evmFlashEngine.getDiagnostics();
      const baseScannerSt = baseSwapScanner.getStatus();
      const lpStatuses = liquidityProviderRegistry.getCachedStatuses();
      const connections = connectionManager.getAllPublic();

      const walletConns = connections.filter((c) =>
        c.id === 'phantom' ||
        c.id === 'metamask' ||
        c.id === 'coinbase_wallet' ||
        c.id === 'walletconnect'
      );

      const evmDiagByChain = new Map(
        multiChainDiag.chainTelemetry.map((c) => [String(c.chainId), c])
      );

      const evmRpcs = evmDiag.chains.map((c) => {
        const mc = evmDiagByChain.get(c.chainId);
        return {
          chainId: c.chainId,
          chainIdNum: c.chainIdNum,
          label: c.label,
          connected: Boolean(c.gasPriceGwei !== null || mc?.rpcOk),
          activeRpcUrl: mc?.activeRpcUrl ?? null,
          gasPriceGwei: c.gasPriceGwei ?? mc?.gasPriceGwei ?? null,
          nativeUsd: mc?.nativeUsd ?? 0,
          nativeSymbol: c.nativeSymbol,
          poolsDiscovered: mc?.poolsDiscovered ?? 0,
          routesEvaluated: mc?.routesEvaluated ?? 0,
          onChainQuotedOk: mc?.onChainQuotedOk ?? 0,
          lastError: mc?.lastError ?? null,
        };
      });

      const aaveChains = evmDiag.chains.map((c) => {
        const mc = evmDiagByChain.get(c.chainId);
        return {
          chainId: c.chainId,
          label: c.label,
          poolAddress: c.aavePool,
          aaveSupported: Boolean(mc?.aaveFlashLoanSupported ?? c.aavePool),
          usdcLiquidityUsd: mc?.aaveUsdcLiquidityUsd ?? 0,
          feePct: mc?.aaveFlashFeePct ?? 0.05,
        };
      });

      const zeroLiveRoutesRootCause: string[] = [];
      if (monitorDiag.counts.liveCount === 0) {
        if (monitorDiag.totalDexCycles === 0 && monitorDiag.dexPollInFlight) {
          zeroLiveRoutesRootCause.push(
            'Initial multi-chain DEX scan cycle is currently running on startup.'
          );
        } else if (monitorDiag.totalDexCycles === 0) {
          zeroLiveRoutesRootCause.push(
            'No DEX discovery cycle has completed yet — check Solana/EVM RPC reachability or cycle timeouts.'
          );
        }
        if (monitorDiag.lastDexCycleError) {
          zeroLiveRoutesRootCause.push(`Last DEX poll error: ${monitorDiag.lastDexCycleError}`);
        }
        if (solDiscoveryDiag.jupiterStats.rateLimited429 > 0 && solDiscoveryDiag.jupiterStats.ok === 0) {
          zeroLiveRoutesRootCause.push(
            `Jupiter Quote API is rate-limiting public requests (429 count: ${solDiscoveryDiag.jupiterStats.rateLimited429}); Raydium fallback active (${solDiscoveryDiag.jupiterStats.nativeRaydiumFallbacks} calls).`
          );
        }
        if (monitorDiag.byVenue.Solana.live === 0 && monitorDiag.byVenue.EVM.live === 0) {
          const topNearMiss = monitorDiag.topNearMissRoutes[0];
          if (topNearMiss) {
            zeroLiveRoutesRootCause.push(
              `Real-time DEX quotes show net negative arbitrage after DEX LP fees, flash-loan premium, gas & slippage (best DEX near-miss: ${topNearMiss.network} ${topNearMiss.pair} gross $${topNearMiss.grossUsd.toFixed(2)} vs total costs $${topNearMiss.totalCostsUsd.toFixed(2)} = net $${topNearMiss.netProfitUsd.toFixed(2)}).`
            );
          } else {
            zeroLiveRoutesRootCause.push(
              'No DEX pair currently exhibits a positive gross spread exceeding flash-loan + swap + gas costs.'
            );
          }
        }
      }

      const whyNotExecutingYet: string[] = [];
      if (envSnap.isSimulationOnly) {
        whyNotExecutingYet.push('Environment mode is Simulation Dry-Run (mainnet broadcast locked).');
      }
      if (!solAutoDiag.authorized) {
        whyNotExecutingYet.push(
          'Solana autonomous execution signer is currently disarmed/paused (fail-safe cold start).'
        );
      }
      if ((solAutoDiag.signerSolBalance ?? 0) < solAutoDiag.minRequiredSol) {
        whyNotExecutingYet.push(
          `Solana backend signer (${solAutoDiag.signerPubkey}) holds ${(solAutoDiag.signerSolBalance ?? 0).toFixed(5)} SOL — fund >= ${solAutoDiag.minRequiredSol} SOL for transaction fees.`
        );
      }
      if (!solAutoDiag.designatedWallet) {
        whyNotExecutingYet.push(
          'No designated profit payout Solana wallet saved/authorized on backend.'
        );
      }
      if (!evmDiag.authorized) {
        whyNotExecutingYet.push(
          'EVM autonomous execution signer is currently disarmed/paused (fail-safe cold start).'
        );
      }
      if (evmDiag.deployedChainsCount === 0) {
        whyNotExecutingYet.push(
          'No EVM FlashLoanArbitrageExecutor contract is deployed & registered on any target EVM chain.'
        );
      } else if (evmDiag.fundedChainsCount === 0) {
        whyNotExecutingYet.push(
          `EVM backend signer (${evmDiag.signerAddress}) has 0 native gas ETH/POL on deployed chains.`
        );
      }
      if (
        solAutoDiag.limits.minNetUsd >= 30 ||
        evmDiag.minAutonomousNetProfitUsd >= 30
      ) {
        whyNotExecutingYet.push(
          `Autonomous execution minimum net profit gate requires >= $${Math.max(solAutoDiag.limits.minNetUsd, evmDiag.minAutonomousNetProfitUsd).toFixed(2)} USD net surplus after flash-loan repayment, gas, swap fees & slippage.`
        );
      }

      const report: PipelineDiagnosticsReport = {
        generatedAt: Date.now(),
        environmentMode: {
          mode: envSnap.mode,
          isLiveMainnet: envSnap.isLiveMainnet,
          isSimulationOnly: envSnap.isSimulationOnly,
          label: envSnap.label,
        },
        rpcs: {
          solana: {
            connected: solDiscoveryDiag.rpcConnected,
            activeRpcUrl: solDiscoveryDiag.activeRpcUrl,
            latencyMs: solDiscoveryDiag.lastRpcLatencyMs,
            latestSlot: solDiscoveryDiag.latestSlot,
            lastError: solDiscoveryDiag.lastRpcError,
          },
          evm: evmRpcs,
        },
        dexs: {
          solana: {
            jupiterAttempts: solDiscoveryDiag.jupiterStats.attempts,
            jupiterOk: solDiscoveryDiag.jupiterStats.ok,
            jupiterRateLimits429: solDiscoveryDiag.jupiterStats.rateLimited429,
            jupiterNoRouteOrError: solDiscoveryDiag.jupiterStats.noRouteOrError,
            raydiumFallbacks: solDiscoveryDiag.jupiterStats.nativeRaydiumFallbacks,
            lastQuoteAt: solDiscoveryDiag.jupiterStats.lastQuoteAt,
            lastError: solDiscoveryDiag.jupiterStats.lastError,
            supportedDexes: solDiscoveryDiag.supportedDexes,
            discoveredTokenCount: solDiscoveryDiag.discoveredTokenCount,
            eligibleTokenCount: solDiscoveryDiag.eligibleTokenCount,
          },
          evm: {
            onChainQuoteAttempts: multiChainDiag.onChainQuoteTelemetry.attempts,
            onChainQuoteSucceeded: multiChainDiag.onChainQuoteTelemetry.succeeded,
            multiHopWethFallback: multiChainDiag.onChainQuoteTelemetry.multiHopWethFallback,
            dexScreenerPoolsTracked: evmRpcs.reduce((acc, c) => acc + c.poolsDiscovered, 0),
            baseMonitoredPools: baseScannerSt.monitoredPoolCount,
            baseRoutesEvaluated: baseScannerSt.routesEvaluated,
            baseLastScannedBlock: baseScannerSt.lastScannedBlock ?? 0,
          },
          providerStatuses: lpStatuses.map((p) => ({
            id: p.id,
            name: p.name,
            ecosystem: p.ecosystem,
            apiConnected: p.apiConnected,
            contractVerified: p.contractVerified,
            txSimulationReady: p.txSimulationReady,
            executionReady: p.executionReady,
            executionStatus: p.executionStatus,
            availableLiquidityUsd: p.availableLiquidityUsd,
          })),
        },
        flashLoanProviders: {
          solend: {
            programId: 'So1endDq2YkqhipRh3WViPa8hdiSpxWy6z3Z6tMCpAo',
            reserveAddress: SOLEND_USDC_RESERVE.toBase58(),
            reserveUsdcLiquidity: solDiscoveryDiag.solendReserveUsdc,
            feePct: solDiscoveryDiag.solendFlashFeePct,
            connected: solDiscoveryDiag.rpcConnected && solDiscoveryDiag.solendReserveUsdc > 0,
          },
          aaveV3: {
            chainsConfigured: aaveChains.length,
            chainsVerified: aaveChains.filter((c) => c.aaveSupported && c.usdcLiquidityUsd > 0).length,
            totalUsdcLiquidityUsd: Math.round(
              aaveChains.reduce((acc, c) => acc + c.usdcLiquidityUsd, 0)
            ),
            chains: aaveChains,
          },
          balancerV2: {
            totalUsdcLiquidityUsd: Math.round(
              multiChainDiag.chainTelemetry.reduce(
                (acc, c) => acc + c.balancerUsdcLiquidityUsd,
                0
              )
            ),
            feePct: 0,
          },
          morphoBlue: {
            baseAddress: baseScannerSt.morphoBlueAddress ?? null,
            feePct: 0,
          },
        },
        smartContracts: {
          evmExecutor: {
            contractName: evmDiag.contractName,
            compilerVersion: evmDiag.compilerVersion,
            bytecodeHash: evmDiag.bytecodeHash,
            bytecodeSizeBytes: evmDiag.bytecodeSizeBytes,
            deployedChainsCount: evmDiag.deployedChainsCount,
            fundedChainsCount: evmDiag.fundedChainsCount,
            totalConfiguredChains: evmDiag.totalConfiguredChains,
            chains: evmDiag.chains.map((c) => ({
              chainId: c.chainId,
              label: c.label,
              contractAddress: c.contractAddress,
              deployedOnChain: c.deployedOnChain,
              paused: c.paused,
              signerAuthorized: c.signerAuthorized,
              signerNativeBalance: c.signerNativeBalance,
              nativeSymbol: c.nativeSymbol,
              explorerUrl: c.explorerUrl ?? '',
            })),
          },
          solanaArchitecture: {
            executorType: 'Atomic Solend CPI FlashBorrow + Jupiter v6 Swap + FlashRepay V0 Tx',
            jupiterProgramId: 'JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4',
            solendProgramId: 'So1endDq2YkqhipRh3WViPa8hdiSpxWy6z3Z6tMCpAo',
            requiresCustomProgram: false,
            summary:
              'Uses audited mainnet Solend Lending & Jupiter V6 programs directly inside an atomic VersionedTransaction with SystemProgram surplus transfer.',
          },
        },
        walletAndSigners: {
          browserWallets: walletConns.map((w) => ({
            id: w.id,
            name: w.name,
            status: w.statusLabel,
            address: w.walletAddress || w.secondaryAddress || w.contractAddress || null,
            network: w.walletChainName || w.selectedNetwork || null,
            detail: w.statusReason ?? w.lastTestReport?.summary ?? null,
          })),
          solanaSigner: {
            pubkey: solAutoDiag.signerPubkey,
            designatedWallet: solAutoDiag.designatedWallet,
            authorized: solAutoDiag.authorized,
            liveTradingEnabled: solAutoDiag.liveTradingEnabled,
            phase: solAutoDiag.phase,
            solBalance: solAutoDiag.signerSolBalance,
            usdcBalance: solAutoDiag.signerUsdcBalance,
            minRequiredSol: solAutoDiag.minRequiredSol,
            lastError: solAutoDiag.lastError,
          },
          evmSigner: {
            address: evmDiag.signerAddress,
            designatedWallet: evmDiag.designatedWallet,
            authorized: evmDiag.authorized,
            liveTradingEnabled: evmDiag.liveTradingEnabled,
            maxGasPriceGwei: evmDiag.maxGasPriceGwei,
            deployedChainsCount: evmDiag.deployedChainsCount,
            fundedChainsCount: evmDiag.fundedChainsCount,
            lastError: evmDiag.lastError,
          },
        },
        scanner: {
          running: monitorDiag.running,
          startedAt: monitorDiag.startedAt,
          totalCexCycles: monitorDiag.totalCexCycles,
          totalDexCycles: monitorDiag.totalDexCycles,
          lastCexCycleAt: monitorDiag.lastCexCycleAt,
          lastCexCycleDurationMs: monitorDiag.lastCexCycleDurationMs,
          lastCexCycleError: monitorDiag.lastCexCycleError,
          lastDexCycleAt: monitorDiag.lastDexCycleAt,
          lastDexCycleDurationMs: monitorDiag.lastDexCycleDurationMs,
          lastDexCycleError: monitorDiag.lastDexCycleError,
          dexPollTimeouts: monitorDiag.dexPollTimeouts,
          dexPollInFlight: monitorDiag.dexPollInFlight,
          counts: {
            total: monitorDiag.counts.totalActiveRoutes,
            live: monitorDiag.counts.liveCount,
            searching: monitorDiag.counts.searchingCount,
            expired: monitorDiag.counts.expiredCount,
            stale: monitorDiag.counts.staleCount,
          },
          byVenue: monitorDiag.byVenue,
          lastSolanaScanAt: solDiscoveryDiag.lastScanAt,
          lastSolanaScanDurationMs: solDiscoveryDiag.lastScanDurationMs,
          lastEvmScanAt: multiChainDiag.lastScanAt,
          lastEvmScanDurationMs: multiChainDiag.lastScanDurationMs,
          zeroLiveRoutesRootCause,
        },
        simulation: {
          solana: solAutoDiag.simulationTelemetry,
          evm: evmDiag.simulationTelemetry,
          baseScanner: {
            routesEvaluated: baseScannerSt.routesEvaluated,
            profitableFound: baseScannerSt.profitableFound,
            simulationsPassed: baseScannerSt.simulationsPassed,
            tradesExecuted: baseScannerSt.tradesExecuted,
            lastError: baseScannerSt.lastError,
          },
        },
        submissionAndReceipts: {
          solana: {
            submitted: solAutoDiag.stats.submitted,
            confirmed: solAutoDiag.stats.confirmed,
            failed: solAutoDiag.stats.failed,
            pendingCount: solAutoDiag.pendingSignaturesCount,
            verifiedProfitUsd: solAutoDiag.stats.totalActualNetUsd,
            verificationMethod: solAutoDiag.receiptVerificationMethod,
            recentReceipts: solAutoDiag.recentReceipts,
          },
          evm: {
            submitted: evmDiag.stats.submitted,
            confirmed: evmDiag.stats.confirmed,
            failed: evmDiag.stats.failed,
            pendingCount: evmDiag.pendingHashesCount,
            totalProfitUsd: evmDiag.stats.totalProfitUsd,
            verificationMethod: evmDiag.receiptVerificationMethod,
            recentReceipts: evmDiag.recentReceipts,
          },
        },
        rejections: {
          whyNotExecutingYet,
          scannerRejectionsByReason: monitorDiag.topRejectionReasons,
          solanaDiscoveryRejections: solDiscoveryDiag.lastRejectionBreakdown,
          evmScannerRejections: multiChainDiag.lastRejectionBreakdown,
          solanaExecutionRejections: solAutoDiag.recentRejections.map((r) => ({
            t: r.t,
            pair: r.pair,
            routeKey: r.routeKey,
            reason: r.reason,
            code: r.reasonCode,
            netUsd: r.netUsd,
          })),
          evmExecutionRejections: evmDiag.recentRejections.map((r) => ({
            t: r.t,
            chainId: r.network,
            pair: r.pair,
            routeKey: r.routeKey,
            reason: r.reason,
            code: r.reasonCode,
            netUsd: r.netUsd,
          })),
          topNearMissCostBreakdowns: monitorDiag.topNearMissRoutes,
        },
        worker: workerHeartbeatRegistry.getStatusSnapshot(),
        persistentTrades: persistentWorkerStore.getRecentTrades(30),
        rpcHealth: rpcHealthMonitor.getSummary(),
      };

      res.setHeader('Cache-Control', 'no-store');
      res.json(report);
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Unable to assemble pipeline diagnostics',
      });
    }
  });

  // --- Autonomous Backend Execution Signer Endpoints (One-Time Auth, Zero Private Key Exposure) ---
  app.get('/api/solana/auto-signer/status', async (req, res) => {
    try {
      const force = req.query.force === '1';
      const status = await autoExecutionEngine.getPublicStatus(force);
      res.setHeader('Cache-Control', 'no-store');
      res.json(status);
    } catch {
      res.status(502).json({ error: 'Unable to query execution signer status' });
    }
  });

  app.post('/api/solana/auto-signer/prepare-auth-tx', async (req, res) => {
    try {
      const { designatedWallet, lamports } = req.body as {
        designatedWallet?: string;
        lamports?: number;
      };
      if (!designatedWallet) {
        res.status(400).json({ error: 'Missing designatedWallet address' });
        return;
      }
      const prepared = await autoExecutionEngine.prepareGasFundingTx(
        designatedWallet,
        lamports
      );
      res.json(prepared);
    } catch (err) {
      res.status(400).json({
        error:
          err instanceof Error
            ? err.message
            : 'Unable to prepare gas authorization tx',
      });
    }
  });

  app.post('/api/solana/auto-signer/authorize', async (req, res) => {
    try {
      const {
        designatedWallet,
        limits,
        authMessage,
        authSignatureBase64,
        gasFundingTx,
      } = req.body as {
        designatedWallet?: string;
        limits?: Record<string, number>;
        authMessage?: string;
        authSignatureBase64?: string;
        gasFundingTx?: string;
      };
      if (!designatedWallet) {
        res.status(400).json({ error: 'Missing designatedWallet address' });
        return;
      }
      const hasProofFields = Boolean(
        (authMessage && authSignatureBase64) ||
          (gasFundingTx && gasFundingTx.length >= 32)
      );
      const status = hasProofFields
        ? await autoExecutionEngine.authorize({
            designatedWallet,
            limits: limits ?? {},
            authMessage,
            authSignatureBase64,
            gasFundingTx,
          })
        : await autoExecutionEngine.setDesignatedWallet(
            designatedWallet,
            limits
          );
      res.json(status);
    } catch (err) {
      res.status(400).json({
        error:
          err instanceof Error
            ? err.message
            : 'Failed to authorize backend execution signer',
      });
    }
  });

  app.post('/api/solana/auto-signer/set-recipient', async (req, res) => {
    try {
      const { designatedWallet, limits } = req.body as {
        designatedWallet?: string;
        limits?: Record<string, number>;
      };
      if (!designatedWallet) {
        res.status(400).json({ error: 'Missing designatedWallet address' });
        return;
      }
      const status = await autoExecutionEngine.setDesignatedWallet(
        designatedWallet,
        limits
      );
      res.json(status);
    } catch (err) {
      res.status(400).json({
        error:
          err instanceof Error
            ? err.message
            : 'Invalid designatedWallet address',
      });
    }
  });

  app.post('/api/solana/auto-signer/resume', async (_req, res) => {
    try {
      const status = await autoExecutionEngine.resume();
      res.json(status);
    } catch (err) {
      res.status(500).json({
        error:
          err instanceof Error
            ? err.message
            : 'Failed to resume Solana autonomous execution',
      });
    }
  });

  app.post('/api/solana/auto-signer/limits', (req, res) => {
    try {
      const status = autoExecutionEngine.updateLimits(req.body ?? {});
      res.json(status);
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Invalid limits payload',
      });
    }
  });

  app.post('/api/solana/auto-signer/revoke', (req, res) => {
    const reason =
      typeof req.body?.reason === 'string' && req.body.reason.trim()
        ? req.body.reason.trim()
        : 'Paused by user';
    const status = autoExecutionEngine.revoke(reason);
    res.json(status);
  });

  // --- Separate EVM Flash-Loan Smart Contract Integration & Execution Architecture ---
  app.get('/api/evm/flash-engine/status', async (_req, res) => {
    try {
      const status = await evmFlashEngine.getStatus();
      mevBotOrchestrator.syncRuntimeInfra({ solanaRpcUrl: SOLANA_RPC_URL });
      res.setHeader('Cache-Control', 'no-store');
      res.json(status);
    } catch {
      res.status(502).json({ error: 'Unable to inspect EVM flash-loan contracts' });
    }
  });

  app.post('/api/evm/flash-engine/prepare-deploy', async (req, res) => {
    try {
      const {
        chainId = 'arbitrum',
        deployerAddress,
        profitDestination,
        maxFlashLoanUsdc,
        maxGasPriceGwei,
      } = req.body as {
        chainId?: SupportedEvmChainId;
        deployerAddress?: string;
        profitDestination?: string;
        maxFlashLoanUsdc?: number;
        maxGasPriceGwei?: number;
      };
      if (!deployerAddress) {
        res.status(400).json({ error: 'Missing deployerAddress' });
        return;
      }
      const prepared = await evmFlashEngine.prepareContractDeployTx({
        chainId,
        deployerAddress,
        profitDestination,
        maxFlashLoanUsdc,
        maxGasPriceGwei,
      });
      res.json(prepared);
    } catch (err) {
      res.status(400).json({
        error:
          err instanceof Error
            ? err.message
            : 'Unable to prepare EVM deployment transaction',
      });
    }
  });

  app.post('/api/evm/flash-engine/register-contract', async (req, res) => {
    try {
      const { chainId, contractAddress } = req.body as {
        chainId?: SupportedEvmChainId;
        contractAddress?: string;
      };
      if (!chainId || !contractAddress) {
        res.status(400).json({ error: 'Missing chainId or contractAddress' });
        return;
      }
      const status = await evmFlashEngine.registerDeployedContract(
        chainId,
        contractAddress
      );
      res.json(status);
    } catch (err) {
      res.status(400).json({
        error:
          err instanceof Error
            ? err.message
            : 'Failed to verify deployed EVM contract',
      });
    }
  });

  app.post('/api/evm/flash-engine/challenge', (req, res) => {
    try {
      const { designatedWallet } = req.body as { designatedWallet?: string };
      if (!designatedWallet) {
        res.status(400).json({ error: 'Missing designatedWallet' });
        return;
      }
      res.json(evmFlashEngine.createAuthChallenge(designatedWallet));
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Invalid wallet address',
      });
    }
  });

  app.post('/api/evm/flash-engine/authorize', (req, res) => {
    try {
      const { designatedWallet, message, signature } = req.body as {
        designatedWallet?: string;
        message?: string;
        signature?: string;
      };
      if (!designatedWallet || !message || !signature) {
        res.status(400).json({ error: 'Missing authorization signature fields' });
        return;
      }
      const status = evmFlashEngine.authorize({
        designatedWallet,
        message,
        signature,
      });
      void multiChainScanner
        .scanMultiChainOpportunities({
          sizeUsd: 500,
          slipBufferPct: 0.1,
          maxPriceImpactPct: 2.5,
        })
        .then((evmScan) => evmFlashEngine.runAutoCycle(evmScan.opportunities))
        .catch(() => {});
      res.json(status);
    } catch (err) {
      res.status(400).json({
        error:
          err instanceof Error ? err.message : 'EVM authorization rejected',
      });
    }
  });

  app.post('/api/evm/flash-engine/set-recipient', (req, res) => {
    try {
      const { designatedWallet } = req.body as { designatedWallet?: string };
      if (!designatedWallet) {
        res.status(400).json({ error: 'Missing designatedWallet' });
        return;
      }
      const status = evmFlashEngine.setDesignatedWallet(designatedWallet);
      void multiChainScanner
        .scanMultiChainOpportunities({
          sizeUsd: 500,
          slipBufferPct: 0.1,
          maxPriceImpactPct: 2.5,
        })
        .then((evmScan) => evmFlashEngine.runAutoCycle(evmScan.opportunities))
        .catch(() => {});
      res.json(status);
    } catch (err) {
      res.status(400).json({
        error:
          err instanceof Error ? err.message : 'Invalid EVM wallet address',
      });
    }
  });

  app.post('/api/evm/flash-engine/resume', (_req, res) => {
    const status = evmFlashEngine.resume();
    void multiChainScanner
      .scanMultiChainOpportunities({
        sizeUsd: 500,
        slipBufferPct: 0.1,
        maxPriceImpactPct: 2.5,
      })
      .then((evmScan) => evmFlashEngine.runAutoCycle(evmScan.opportunities))
      .catch(() => {});
    res.json(status);
  });

  app.post('/api/evm/flash-engine/revoke', async (_req, res) => {
    await mrFlashBridge.setAutoExecuteEnabled(false);
    res.json(evmFlashEngine.revoke());
  });

  app.post('/api/evm/flash-engine/limits', (req, res) => {
    try {
      res.json(evmFlashEngine.updateLimits(req.body ?? {}));
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Invalid EVM limits payload',
      });
    }
  });

  app.post('/api/evm/flash-engine/prepare-configure', async (req, res) => {
    try {
      const { chainId, ownerAddress, extraTokens, extraRouters } = req.body as {
        chainId?: SupportedEvmChainId;
        ownerAddress?: string;
        extraTokens?: string[];
        extraRouters?: string[];
      };
      if (!chainId || !ownerAddress) {
        res.status(400).json({ error: 'Missing chainId or ownerAddress' });
        return;
      }
      const prepared = await evmFlashEngine.prepareConfigureExecutorTx({
        chainId,
        ownerAddress,
        extraTokens,
        extraRouters,
      });
      res.json(prepared);
    } catch (err) {
      res.status(400).json({
        error:
          err instanceof Error
            ? err.message
            : 'Unable to prepare executor allowlist configuration',
      });
    }
  });

  app.post('/api/evm/flash-engine/prepare-trade-tx', async (req, res) => {
    try {
      const {
        chainId,
        fromAddress,
        providerType,
        borrowAsset,
        borrowAmountRaw,
        minProfitRaw,
        deadlineSeconds,
        steps,
      } = req.body as {
        chainId?: SupportedEvmChainId | string;
        fromAddress?: string;
        providerType?: 'aave' | 'balancer' | 'morpho' | 'base_auto';
        borrowAsset?: string;
        borrowAmountRaw?: string;
        minProfitRaw?: string;
        deadlineSeconds?: number;
        steps?: Array<{
          dexKind: 0 | 1 | 2 | 3 | 4;
          router: string;
          tokenIn: string;
          tokenOut: string;
          amountInRaw: string;
          minAmountOutRaw: string;
          uniV3Fee?: number;
          curveI?: number;
          curveJ?: number;
          balancerPoolId?: string;
        }>;
      };
      const connectedWallet =
        typeof req.body?.connectedWallet === 'string'
          ? req.body.connectedWallet.trim()
          : '';
      if (!chainId || !fromAddress || !borrowAsset || !borrowAmountRaw || !Array.isArray(steps) || steps.length < 2) {
        res.status(400).json({ error: 'Missing EVM flash trade execution parameters' });
        return;
      }
      if (
        connectedWallet &&
        fromAddress.toLowerCase() !== connectedWallet.toLowerCase()
      ) {
        res.status(403).json({
          error: `Connected wallet address (${connectedWallet}) does not match transaction authorization address (${fromAddress}).`,
        });
        return;
      }
      const nativeUsdPriceBody =
        typeof req.body?.nativeUsdPrice === 'number' &&
        Number.isFinite(req.body.nativeUsdPrice) &&
        req.body.nativeUsdPrice > 0
          ? req.body.nativeUsdPrice
          : multiChainScanner
              .getDiagnostics()
              .chainTelemetry.find((c) => c.chainId === chainId)?.nativeUsd;
      const prepared = await evmFlashEngine.prepareTradeTx({
        chainId,
        fromAddress,
        providerType,
        borrowAsset,
        borrowAmountRaw,
        minProfitRaw,
        deadlineSeconds,
        nativeUsdPrice: nativeUsdPriceBody,
        steps,
      });
      res.json(prepared);
    } catch (err) {
      res.status(400).json({
        error:
          err instanceof Error
            ? err.message
            : 'Unable to prepare EVM flash arbitrage transaction',
      });
    }
  });

  app.post('/api/evm/flash-engine/track-tx', (req, res) => {
    try {
      const { chainId, txHash, pair, routeKey, borrowDecimals } = req.body as {
        chainId?: SupportedEvmChainId | string;
        txHash?: string;
        pair?: string;
        routeKey?: string;
        borrowDecimals?: number;
      };
      if (!chainId || !txHash || !pair) {
        res.status(400).json({ error: 'Missing chainId, txHash, or pair' });
        return;
      }
      const tracked = evmFlashEngine.trackWalletSubmittedTx({
        chainId,
        txHash,
        pair,
        routeKey,
        borrowDecimals,
      });
      res.json(tracked);
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to track EVM tx',
      });
    }
  });

  app.post('/api/evm/flash-engine/execute', async (req, res) => {
    try {
      const sizeUsd = Math.max(25, Math.min(50_000, Number(req.body?.sizeUsd) || 500));
      const slipBufferPct = Math.max(0.01, Math.min(2, Number(req.body?.slipBufferPct) || 0.1));
      const evmScan = await multiChainScanner.scanMultiChainOpportunities({
        sizeUsd,
        slipBufferPct,
        maxPriceImpactPct: 2.5,
        force: true,
      });
      const result = await evmFlashEngine.runAutoCycle(evmScan.opportunities);
      res.json({ ...result, scannedRoutes: evmScan.opportunities.length });
    } catch (err) {
      res.status(502).json({
        error: err instanceof Error ? err.message : 'EVM execution cycle failed',
      });
    }
  });

  app.get('/api/evm/flash-engine/base-scanner', async (req, res) => {
    try {
      const scanNow = req.query.scan === '1';
      const status = scanNow
        ? await baseSwapScanner.scanOnce(false)
        : baseSwapScanner.getStatus();
      res.setHeader('Cache-Control', 'no-store');
      res.json(status);
    } catch (err) {
      res.status(502).json({
        error: err instanceof Error ? err.message : 'Base scanner unavailable',
      });
    }
  });

  app.post('/api/evm/flash-engine/base-scanner/start', (_req, res) => {
    res.json(baseSwapScanner.start());
  });

  app.post('/api/evm/flash-engine/base-scanner/stop', (_req, res) => {
    res.json(baseSwapScanner.stop());
  });

  // --- Unified 5-Provider Liquidity & Execution Integration Status (Aave V3, Uniswap, Aerodrome, Raydium, Orca) ---
  app.get('/api/liquidity-providers/status', async (req, res) => {
    try {
      const force = req.query.force === '1';
      const providers = await liquidityProviderRegistry.inspectAllProviders({ force });
      res.setHeader('Cache-Control', 'no-store');
      res.json({
        providers,
        at: Date.now(),
      });
    } catch (err) {
      res.status(502).json({
        error:
          err instanceof Error
            ? err.message
            : 'Unable to inspect liquidity providers',
      });
    }
  });

  // --- Manual Integration & Encrypted Connection Management System (15 Integrations) ---
  app.get('/api/connections', (_req, res) => {
    const connections = connectionManager.getAllPublic();
    res.setHeader('Cache-Control', 'no-store');
    res.json({
      connections,
      summary: {
        total: connections.length,
        connected: connections.filter((c) => c.status === 'connected_successfully')
          .length,
        awaiting: connections.filter(
          (c) =>
            c.status === 'awaiting_authorization' ||
            c.status === 'awaiting_configuration'
        ).length,
        failed: connections.filter(
          (c) =>
            c.status === 'authentication_failed' ||
            c.status === 'network_mismatch' ||
            c.status === 'integration_unavailable'
        ).length,
      },
      at: Date.now(),
    });
  });

  app.post('/api/connections/:id/save', (req, res) => {
    const id = req.params.id as IntegrationId;
    try {
      const updated = connectionManager.saveConnection(id, req.body ?? {});
      res.json({ connection: updated });
    } catch (err) {
      const conn = connectionManager.getPublic(id);
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Invalid connection config',
        connection: conn,
      });
    }
  });

  app.post('/api/connections/:id/test', async (req, res) => {
    const id = req.params.id as IntegrationId;
    try {
      if (req.body && Object.keys(req.body).length > 0) {
        connectionManager.saveConnection(id, req.body);
      }
      const result = await connectionManager.testConnection(id);
      res.json(result);
    } catch (err) {
      const conn = connectionManager.getPublic(id);
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Connection verification failed',
        connection: conn,
      });
    }
  });

  app.post('/api/connections/:id/disconnect', (req, res) => {
    const id = req.params.id as IntegrationId;
    try {
      const connection = connectionManager.disconnect(id);
      res.json({ connection });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to disconnect integration',
      });
    }
  });

  app.post('/api/connections/:id/reconnect', async (req, res) => {
    const id = req.params.id as IntegrationId;
    try {
      const connection = await connectionManager.reconnect(id);
      res.json({ connection });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to reconnect integration',
      });
    }
  });

  app.post('/api/connections/test-all', async (req, res) => {
    try {
      const ids = Array.isArray(req.body?.ids) ? (req.body.ids as IntegrationId[]) : undefined;
      const result = await connectionManager.testAllConnections(ids);
      res.setHeader('Cache-Control', 'no-store');
      res.json(result);
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Batch connection verification failed',
      });
    }
  });

  app.post('/api/connections/:id/wallet-sync', (req, res) => {
    const id = req.params.id;
    if (
      id !== 'metamask' &&
      id !== 'trust_wallet' &&
      id !== 'walletconnect' &&
      id !== 'phantom' &&
      id !== 'coinbase_wallet'
    ) {
      res.status(400).json({
        error: 'Wallet sync only valid for MetaMask, Trust Wallet, Coinbase Wallet, WalletConnect, or Phantom',
      });
      return;
    }
    try {
      const payload = req.body ?? {};
      const connection = connectionManager.syncWalletConnection(id, payload);
      const mevBotStatus = mevBotOrchestrator.syncConnectedWalletSession({
        providerName:
          typeof payload.providerName === 'string' && payload.providerName.trim()
            ? payload.providerName.trim()
            : connection.name,
        address: typeof payload.address === 'string' ? payload.address : null,
        network: typeof payload.network === 'string' ? payload.network : undefined,
        chainId: payload.chainId ?? null,
        haltAutoTradingOnInvalidSession: Boolean(payload.haltAutoTradingOnInvalidSession),
        invalidateReason:
          typeof payload.invalidateReason === 'string' ? payload.invalidateReason : undefined,
      });
      res.json({ connection, mevBotStatus });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Wallet sync failed',
      });
    }
  });

  app.get('/api/connections/walletconnect/public-config', (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.json(connectionManager.getWalletConnectPublicConfig());
  });

  app.get('/api/production/test-suite', async (_req, res) => {
    try {
      const suite = await runProductionTestSuite({
        connectionManager,
        evmEngine: evmFlashEngine,
        solanaDiscovery: discoveryEngine,
        solanaAutoExec: autoExecutionEngine,
        mexcEngine: mexcSpotEngine,
        liquidityRegistry: liquidityProviderRegistry,
        mevRelayEngine,
      });
      res.setHeader('Cache-Control', 'no-store');
      res.json(suite);
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Production test suite failed',
      });
    }
  });

  app.post('/api/production/test-suite', async (_req, res) => {
    try {
      const suite = await runProductionTestSuite({
        connectionManager,
        evmEngine: evmFlashEngine,
        solanaDiscovery: discoveryEngine,
        solanaAutoExec: autoExecutionEngine,
        mexcEngine: mexcSpotEngine,
        liquidityRegistry: liquidityProviderRegistry,
        mevRelayEngine,
      });
      res.setHeader('Cache-Control', 'no-store');
      res.json(suite);
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Production test suite failed',
      });
    }
  });

  app.get('/api/audit/readiness', async (_req, res) => {
    try {
      const audit = await runProductionReadinessAudit({
        connectionManager,
        evmEngine: evmFlashEngine,
        solanaDiscovery: discoveryEngine,
        solanaAutoExec: autoExecutionEngine,
        mexcEngine: mexcSpotEngine,
        liquidityRegistry: liquidityProviderRegistry,
        mevRelayEngine,
        retestAllFirst: false,
      });
      res.setHeader('Cache-Control', 'no-store');
      res.json(audit);
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Unable to generate readiness audit',
      });
    }
  });

  app.post('/api/audit/run', async (req, res) => {
    try {
      const retestAllFirst = req.body?.retestAllFirst !== false;
      const audit = await runProductionReadinessAudit({
        connectionManager,
        evmEngine: evmFlashEngine,
        solanaDiscovery: discoveryEngine,
        solanaAutoExec: autoExecutionEngine,
        mexcEngine: mexcSpotEngine,
        liquidityRegistry: liquidityProviderRegistry,
        mevRelayEngine,
        retestAllFirst,
      });
      res.setHeader('Cache-Control', 'no-store');
      res.json(audit);
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Production readiness audit failed',
      });
    }
  });

  app.post('/api/audit/activate-live', async (req, res) => {
    try {
      const retestAllFirst = req.body?.retestAllFirst === true;
      const preAudit = await runProductionReadinessAudit({
        connectionManager,
        evmEngine: evmFlashEngine,
        solanaDiscovery: discoveryEngine,
        solanaAutoExec: autoExecutionEngine,
        mexcEngine: mexcSpotEngine,
        liquidityRegistry: liquidityProviderRegistry,
        mevRelayEngine,
        retestAllFirst,
      });

      const failedMandatoryGates = (preAudit.safetyValidationGates ?? []).filter(
        (g) => g.key !== 'explicit_live_activation' && !g.passed
      );
      const blockedBy: string[] = [
        ...failedMandatoryGates.map((g) => `${g.label}: ${g.detail}`),
        ...preAudit.securityIssues,
      ];
      if (!preAudit.overallReadyForMainnet && blockedBy.length === 0) {
        blockedBy.push(...preAudit.remainingActions);
      }

      if (failedMandatoryGates.length > 0 || preAudit.securityIssues.length > 0 || !preAudit.overallReadyForMainnet) {
        res.status(400).json({
          activated: false,
          error:
            blockedBy[0] ||
            'Cannot activate live mainnet trading until all mandatory safety validation gates pass.',
          blockedBy,
          audit: preAudit,
        });
        return;
      }

      const environment = executionEnvironmentManager.setMode('mainnet');
      const activatedAudit = await runProductionReadinessAudit({
        connectionManager,
        evmEngine: evmFlashEngine,
        solanaDiscovery: discoveryEngine,
        solanaAutoExec: autoExecutionEngine,
        mexcEngine: mexcSpotEngine,
        liquidityRegistry: liquidityProviderRegistry,
        mevRelayEngine,
        retestAllFirst: false,
      });

      res.setHeader('Cache-Control', 'no-store');
      res.json({
        activated: true,
        environment,
        audit: activatedAudit,
      });
    } catch (err) {
      res.status(500).json({
        activated: false,
        error: err instanceof Error ? err.message : 'Live mainnet activation check failed',
      });
    }
  });

  // --- Manual Smart Contract Deployment, Verification & Registry Endpoints ---
  app.get('/api/contracts/registry', (_req, res) => {
    try {
      res.setHeader('Cache-Control', 'no-store');
      res.json(evmFlashEngine.getContractRegistryAll());
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'Unable to load contract registry',
      });
    }
  });

  app.post('/api/contracts/prepare-deploy', async (req, res) => {
    try {
      const {
        chainId,
        deployerAddress,
        profitDestination,
        maxFlashLoanUsdc,
        maxGasPriceGwei,
      } = (req.body ?? {}) as {
        chainId?: string;
        deployerAddress?: string;
        profitDestination?: string;
        maxFlashLoanUsdc?: number;
        maxGasPriceGwei?: number;
      };
      if (!chainId || typeof chainId !== 'string') {
        res.status(400).json({ error: 'Missing chainId' });
        return;
      }
      if (!deployerAddress || !/^0x[a-fA-F0-9]{40}$/.test(deployerAddress.trim())) {
        res.status(400).json({ error: 'Invalid deployerAddress' });
        return;
      }
      if (profitDestination && !/^0x[a-fA-F0-9]{40}$/.test(profitDestination.trim())) {
        res.status(400).json({ error: 'Invalid profitDestination address' });
        return;
      }
      const prepared = await evmFlashEngine.prepareContractDeployTx({
        chainId: chainId.trim(),
        deployerAddress: deployerAddress.trim(),
        profitDestination: profitDestination?.trim() || undefined,
        maxFlashLoanUsdc:
          typeof maxFlashLoanUsdc === 'number' && Number.isFinite(maxFlashLoanUsdc)
            ? maxFlashLoanUsdc
            : undefined,
        maxGasPriceGwei:
          typeof maxGasPriceGwei === 'number' && Number.isFinite(maxGasPriceGwei)
            ? maxGasPriceGwei
            : undefined,
      });
      res.setHeader('Cache-Control', 'no-store');
      res.json(prepared);
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to prepare contract deployment tx',
      });
    }
  });

  app.post('/api/contracts/prepare-set-profit-destination', async (req, res) => {
    try {
      const { chainId, callerAddress, profitDestination } = (req.body ?? {}) as {
        chainId?: string;
        callerAddress?: string;
        profitDestination?: string;
      };
      if (!chainId || typeof chainId !== 'string') {
        res.status(400).json({ error: 'Missing chainId' });
        return;
      }
      if (!callerAddress || typeof callerAddress !== 'string') {
        res.status(400).json({ error: 'Missing callerAddress' });
        return;
      }
      const prepared = await evmFlashEngine.prepareSetProfitDestinationTx({
        chainId: chainId.trim(),
        callerAddress: callerAddress.trim(),
        profitDestination: profitDestination?.trim() || undefined,
      });
      res.setHeader('Cache-Control', 'no-store');
      res.json({ ok: true, ...prepared });
    } catch (err) {
      res.status(400).json({
        ok: false,
        error:
          err instanceof Error
            ? err.message
            : 'Unable to prepare setProfitDestination transaction',
      });
    }
  });

  app.post('/api/contracts/register', async (req, res) => {
    try {
      const {
        chainId,
        contractAddress,
        contractName,
        deployTxHash,
        deploymentBlockNumber,
        verifiedSourceUrl,
        customAbiJson,
        requiredRouters,
        requiredTokens,
      } = (req.body ?? {}) as {
        chainId?: string;
        contractAddress?: string;
        contractName?: string;
        deployTxHash?: string;
        deploymentBlockNumber?: number;
        verifiedSourceUrl?: string;
        customAbiJson?: string;
        requiredRouters?: string[];
        requiredTokens?: string[];
      };
      if (!chainId || typeof chainId !== 'string') {
        res.status(400).json({ error: 'Missing chainId' });
        return;
      }
      if (!contractAddress || !/^0x[a-fA-F0-9]{40}$/.test(contractAddress.trim())) {
        res.status(400).json({ error: 'Invalid contractAddress' });
        return;
      }
      if (customAbiJson && customAbiJson.trim()) {
        try {
          const parsed = JSON.parse(customAbiJson);
          if (!Array.isArray(parsed)) {
            res.status(400).json({ error: 'customAbiJson must be a JSON array' });
            return;
          }
        } catch {
          res.status(400).json({ error: 'customAbiJson is not valid JSON' });
          return;
        }
      }
      const entry = await evmFlashEngine.registerDeployedContract(
        chainId.trim(),
        contractAddress.trim(),
        {
          contractName: typeof contractName === 'string' ? contractName.trim() : undefined,
          deployTxHash: typeof deployTxHash === 'string' && deployTxHash.trim() ? deployTxHash.trim() : undefined,
          deploymentBlockNumber:
            typeof deploymentBlockNumber === 'number' && Number.isFinite(deploymentBlockNumber)
              ? deploymentBlockNumber
              : undefined,
          verifiedSourceUrl:
            typeof verifiedSourceUrl === 'string' && verifiedSourceUrl.trim()
              ? verifiedSourceUrl.trim()
              : undefined,
          customAbiJson:
            typeof customAbiJson === 'string' && customAbiJson.trim()
              ? customAbiJson.trim()
              : undefined,
          requiredRouters: Array.isArray(requiredRouters)
            ? requiredRouters.filter((a) => typeof a === 'string' && /^0x[a-fA-F0-9]{40}$/.test(a.trim()))
            : undefined,
          requiredTokens: Array.isArray(requiredTokens)
            ? requiredTokens.filter((a) => typeof a === 'string' && /^0x[a-fA-F0-9]{40}$/.test(a.trim()))
            : undefined,
        }
      );
      res.setHeader('Cache-Control', 'no-store');
      res.json({
        entry,
        registry: evmFlashEngine.getContractRegistryAll(),
      });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to register smart contract',
      });
    }
  });

  app.post('/api/contracts/verify', async (req, res) => {
    try {
      const { chainId, contractAddress, customAbiJson, verifiedSourceUrl } = (req.body ?? {}) as {
        chainId?: string;
        contractAddress?: string;
        customAbiJson?: string;
        verifiedSourceUrl?: string;
      };
      if (!chainId || typeof chainId !== 'string') {
        res.status(400).json({ error: 'Missing chainId' });
        return;
      }
      const result = await evmFlashEngine.verifyDeployedContract(chainId.trim(), {
        contractAddress: typeof contractAddress === 'string' ? contractAddress.trim() : undefined,
        customAbiJson: typeof customAbiJson === 'string' && customAbiJson.trim() ? customAbiJson.trim() : undefined,
        verifiedSourceUrl:
          typeof verifiedSourceUrl === 'string' && verifiedSourceUrl.trim()
            ? verifiedSourceUrl.trim()
            : undefined,
      });
      res.setHeader('Cache-Control', 'no-store');
      res.json({
        result,
        registry: evmFlashEngine.getContractRegistryAll(),
      });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Contract verification failed',
      });
    }
  });

  app.post('/api/contracts/test', async (req, res) => {
    try {
      const { chainId, contractAddress, expectedOwner, extraTokens, extraRouters } =
        (req.body ?? {}) as {
          chainId?: string;
          contractAddress?: string;
          expectedOwner?: string;
          extraTokens?: string[];
          extraRouters?: string[];
        };
      if (!chainId || typeof chainId !== 'string') {
        res.status(400).json({ error: 'Missing chainId' });
        return;
      }
      const result = await evmFlashEngine.testDeployedContract(chainId.trim(), {
        contractAddress: typeof contractAddress === 'string' ? contractAddress.trim() : undefined,
        expectedOwner: typeof expectedOwner === 'string' ? expectedOwner.trim() : undefined,
        extraTokens: Array.isArray(extraTokens) ? extraTokens : undefined,
        extraRouters: Array.isArray(extraRouters) ? extraRouters : undefined,
      });
      res.setHeader('Cache-Control', 'no-store');
      res.json({
        result,
        registry: evmFlashEngine.getContractRegistryAll(),
      });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Contract execution test failed',
      });
    }
  });

  app.post('/api/contracts/prepare-configure', async (req, res) => {
    try {
      const { chainId, ownerAddress, extraTokens, extraRouters } = (req.body ?? {}) as {
        chainId?: string;
        ownerAddress?: string;
        extraTokens?: string[];
        extraRouters?: string[];
      };
      if (!chainId || typeof chainId !== 'string') {
        res.status(400).json({ error: 'Missing chainId' });
        return;
      }
      if (!ownerAddress || !/^0x[a-fA-F0-9]{40}$/.test(ownerAddress.trim())) {
        res.status(400).json({ error: 'Invalid ownerAddress' });
        return;
      }
      const prepared = await evmFlashEngine.prepareConfigureExecutorTx({
        chainId: chainId.trim() as SupportedEvmChainId,
        ownerAddress: ownerAddress.trim(),
        extraTokens: Array.isArray(extraTokens) ? extraTokens : undefined,
        extraRouters: Array.isArray(extraRouters) ? extraRouters : undefined,
      });
      res.setHeader('Cache-Control', 'no-store');
      res.json(prepared);
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to prepare allowlist tx',
      });
    }
  });

  app.post('/api/contracts/prepare-pause', async (req, res) => {
    try {
      const { chainId, callerAddress, pause } = (req.body ?? {}) as {
        chainId?: string;
        callerAddress?: string;
        pause?: boolean;
      };
      if (!chainId || typeof chainId !== 'string') {
        res.status(400).json({ error: 'Missing chainId' });
        return;
      }
      if (!callerAddress || !/^0x[a-fA-F0-9]{40}$/.test(callerAddress.trim())) {
        res.status(400).json({ error: 'Invalid callerAddress' });
        return;
      }
      const prepared = await evmFlashEngine.prepareEmergencyPauseTx({
        chainId: chainId.trim(),
        callerAddress: callerAddress.trim(),
        pause: Boolean(pause),
      });
      res.setHeader('Cache-Control', 'no-store');
      res.json(prepared);
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to prepare pause transaction',
      });
    }
  });

  app.post('/api/contracts/disconnect', (req, res) => {
    try {
      const { chainId } = (req.body ?? {}) as { chainId?: string };
      if (!chainId || typeof chainId !== 'string') {
        res.status(400).json({ error: 'Missing chainId' });
        return;
      }
      const out = evmFlashEngine.disconnectDeployedContract(chainId.trim());
      res.setHeader('Cache-Control', 'no-store');
      res.json({
        ...out,
        registry: evmFlashEngine.getContractRegistryAll(),
      });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to disconnect contract',
      });
    }
  });

  app.get('/api/evm/balances', async (req, res) => {
    try {
      const address = String(req.query.address || '').trim();
      const chainId = String(req.query.chainId || 'ethereum').trim();
      if (!/^0x[a-fA-F0-9]{40}$/.test(address)) {
        res.status(400).json({ error: 'Invalid EVM wallet address' });
        return;
      }
      const result = await evmFlashEngine.getEvmWalletBalances(chainId, address);
      res.setHeader('Cache-Control', 'no-store');
      res.json(result);
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to retrieve EVM balances',
      });
    }
  });

  app.post('/api/connections/:id/dex-action', async (req, res) => {
    const id = req.params.id as IntegrationId;
    const action = req.body?.action;
    if (
      action !== 'connectivity' &&
      action !== 'pools' &&
      action !== 'quote' &&
      action !== 'pairs'
    ) {
      res.status(400).json({
        error: 'Invalid DEX action (expected connectivity, pools, quote, or pairs)',
      });
      return;
    }
    try {
      const result = await connectionManager.runDexAction(id, action);
      res.setHeader('Cache-Control', 'no-store');
      res.json(result);
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'DEX action failed',
      });
    }
  });

  // --- Official MEXC Spot V3 Integration Endpoints ---
  app.get('/api/mexc/status', (_req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    res.json(mexcSpotEngine.getStatus());
  });

  app.get('/api/mexc/pairs', async (req, res) => {
    try {
      if (req.query.refresh === '1' || mexcSpotEngine.getDiscoveredSymbols(1).length === 0) {
        await mexcSpotEngine.refreshExchangeInfo();
      }
      const books = mexcSpotEngine.getMonitoredBooks();
      const symbols = mexcSpotEngine.getDiscoveredSymbols(120);
      res.setHeader('Cache-Control', 'no-store');
      res.json({
        books,
        symbols,
        discoveredCount: symbols.length,
        at: Date.now(),
      });
    } catch (err) {
      res.status(502).json({
        error: err instanceof Error ? err.message : 'Unable to fetch MEXC pairs',
      });
    }
  });

  app.get('/api/mexc/depth', async (req, res) => {
    try {
      const symbol = String(req.query.symbol || 'BTCUSDT').toUpperCase();
      const limit = Math.max(5, Math.min(50, Number(req.query.limit) || 20));
      const depth = await mexcSpotEngine.fetchOrderBookDepth(symbol, limit);
      res.setHeader('Cache-Control', 'no-store');
      res.json(depth);
    } catch (err) {
      res.status(502).json({
        error: err instanceof Error ? err.message : 'Unable to fetch MEXC depth',
      });
    }
  });

  app.get('/api/mexc/arbitrage', async (req, res) => {
    try {
      const sizeUsd = Math.max(25, Math.min(50_000, Number(req.query.sizeUsd) || 500));
      const cexSnap = await getFreshCexSnapshot(false);
      const cachedDex = continuousMonitor
        .getStatus({ limit: 40 })
        .routes.map((r) => r.rawDexOpportunity)
        .filter((r): r is NonNullable<typeof r> => Boolean(r));
      const opportunities = mexcSpotEngine.evaluateCrossExchangeOpportunities({
        cexSnapshot: cexSnap,
        dexOpportunities: cachedDex,
        sizeUsd,
      });
      res.setHeader('Cache-Control', 'no-store');
      res.json({
        opportunities: opportunities.slice(0, 60),
        totalEvaluated: opportunities.length,
        positiveCount: opportunities.filter((o) => o.netUsd > 0 && !o.stale).length,
        at: Date.now(),
      });
    } catch (err) {
      res.status(502).json({
        error: err instanceof Error ? err.message : 'Unable to evaluate MEXC arbitrage',
      });
    }
  });

  app.get('/api/mexc/account', async (_req, res) => {
    try {
      const acct = await mexcSpotEngine.fetchAccountInfo();
      res.setHeader('Cache-Control', 'no-store');
      res.json(acct);
    } catch (err) {
      res.status(401).json({
        error: err instanceof Error ? err.message : 'MEXC account authentication required',
      });
    }
  });

  app.get('/api/mexc/orders', async (req, res) => {
    try {
      const symbol = req.query.symbol ? String(req.query.symbol).toUpperCase() : undefined;
      let openOrders = mexcSpotEngine.getStatus().openOrders;
      if (mexcSpotEngine.hasCredentials()) {
        openOrders = await mexcSpotEngine.fetchOpenOrders(symbol);
      }
      res.setHeader('Cache-Control', 'no-store');
      res.json({
        openOrders,
        trackedOrders: mexcSpotEngine.getTrackedOrders(),
        recentExecutions: mexcSpotEngine.getStatus().recentExecutions,
        at: Date.now(),
      });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to retrieve MEXC orders',
      });
    }
  });

  app.get('/api/mexc/trades', async (req, res) => {
    try {
      const symbol = String(req.query.symbol || 'BTCUSDT').toUpperCase();
      const limit = Math.max(1, Math.min(100, Number(req.query.limit) || 20));
      const trades = await mexcSpotEngine.fetchTradeHistory(symbol, limit);
      res.setHeader('Cache-Control', 'no-store');
      res.json({ symbol, trades, at: Date.now() });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Unable to query MEXC trade history',
      });
    }
  });

  app.post('/api/mexc/configure', (req, res) => {
    try {
      const { apiKey, secretKey, ipRestrictionNote, permissionsSummary } = req.body as {
        apiKey?: string;
        secretKey?: string;
        ipRestrictionNote?: string;
        permissionsSummary?: string;
      };
      const connection = connectionManager.saveConnection('mexc', {
        selectedNetwork: 'MEXC Spot V3',
        apiKey,
        secretKey,
        ipRestrictionNote,
        permissionsSummary,
      });
      res.json({
        connection,
        mexcStatus: mexcSpotEngine.getStatus(),
      });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Invalid MEXC API configuration',
      });
    }
  });

  app.post('/api/mexc/test', async (_req, res) => {
    try {
      const cexSnap = continuousMonitor.getMarketSnapshot();
      const report = await mexcSpotEngine.runIndependentTests(cexSnap);
      const connRes = await connectionManager.testConnection('mexc');
      res.json({
        report,
        connection: connRes.connection,
        mexcStatus: mexcSpotEngine.getStatus(),
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : 'MEXC verification failed',
      });
    }
  });

  app.post('/api/mexc/order/test', async (req, res) => {
    try {
      const { symbol = 'BTCUSDT', side = 'BUY', type = 'LIMIT', quantity, price } =
        req.body as {
          symbol?: string;
          side?: 'BUY' | 'SELL';
          type?: 'LIMIT' | 'MARKET' | 'LIMIT_MAKER' | 'IMMEDIATE_OR_CANCEL' | 'FILL_OR_KILL';
          quantity?: number;
          price?: number;
        };
      const result = await mexcSpotEngine.placeTestOrder({
        symbol,
        side,
        type,
        quantity,
        price,
      });
      res.json(result);
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'MEXC /api/v3/order/test rejected',
      });
    }
  });

  app.post('/api/mexc/order', async (req, res) => {
    try {
      const { symbol, side, type = 'LIMIT', quantity, price, newClientOrderId } = req.body as {
        symbol?: string;
        side?: 'BUY' | 'SELL';
        type?: 'LIMIT' | 'MARKET' | 'LIMIT_MAKER' | 'IMMEDIATE_OR_CANCEL' | 'FILL_OR_KILL';
        quantity?: number;
        price?: number;
        newClientOrderId?: string;
      };
      if (!symbol || !side || !quantity) {
        res.status(400).json({ error: 'Missing symbol, side, or quantity' });
        return;
      }
      const order = await mexcSpotEngine.placeOrder({
        symbol,
        side,
        type,
        quantity: Number(quantity),
        price: price !== undefined ? Number(price) : undefined,
        newClientOrderId,
      });
      res.json({ order });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'MEXC order placement failed',
      });
    }
  });

  app.delete('/api/mexc/order', async (req, res) => {
    try {
      const symbol = String(req.query.symbol || req.body?.symbol || '').toUpperCase();
      const orderId = req.query.orderId ? String(req.query.orderId) : req.body?.orderId;
      if (!symbol || !orderId) {
        res.status(400).json({ error: 'Missing symbol or orderId' });
        return;
      }
      const order = await mexcSpotEngine.cancelOrder(symbol, { orderId });
      res.json({ order });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'MEXC order cancellation failed',
      });
    }
  });

  app.post('/api/mexc/auto-exec/config', (req, res) => {
    try {
      const config = mexcSpotEngine.updateAutoExecConfig(req.body ?? {});
      res.json({
        autoExecConfig: config,
        mexcStatus: mexcSpotEngine.getStatus(),
      });
    } catch (err) {
      res.status(400).json({
        error: err instanceof Error ? err.message : 'Cannot update MEXC auto-execution config',
      });
    }
  });

  // --- Dynamic All-Cryptocurrency Multi-Chain DEX & Multi-Strategy Arbitrage Scanner ---
  const executeUnifiedDexScan = async (params: {
    force?: boolean;
    strategy?: string;
    network?: string;
    sizeUsd?: number;
    slipBufferPct?: number;
    priorityMicroLamports?: number;
    maxPriceImpactPct?: number;
  }) => {
    const force = Boolean(params.force);
    const strategyParam = String(params.strategy || '').trim();
    const networkParam = String(params.network || '').trim().toLowerCase();
    const sizeUsd = Math.max(25, Math.min(50_000, Number(params.sizeUsd) || 500));
    const slipBufferPct = Math.max(0.01, Math.min(2, Number(params.slipBufferPct) || 0.1));
    const priorityMicroLamports = Math.max(
      1_000,
      Math.min(1_000_000, Number(params.priorityMicroLamports) || 25_000)
    );
    const maxPriceImpactPct = Math.max(
      0.2,
      Math.min(10, Number(params.maxPriceImpactPct) || 2.5)
    );

    const liveSnap = continuousMonitor.getMarketSnapshot();
    const liveCexBooks = liveSnap?.books;
    const getMid = (sym: string): number | undefined => {
      if (!liveCexBooks) return undefined;
      for (const book of Object.values(liveCexBooks)) {
        const entry = book?.[`${sym}USDT`] ?? book?.[`${sym}USD`];
        if (entry && entry.bid > 0 && entry.ask > 0) {
          return (entry.bid + entry.ask) / 2;
        }
      }
      return undefined;
    };

    const [solanaScan, evmScan] = await Promise.all([
      discoveryEngine.runFullDynamicScan({
        sizeUsd,
        slipBufferPct,
        priorityMicroLamports,
        maxPriceImpactPct,
        force,
      }),
      multiChainScanner.scanMultiChainOpportunities({
        sizeUsd,
        slipBufferPct,
        maxPriceImpactPct,
        nativePrices: {
          ETH: getMid('ETH'),
          POL: getMid('POL') ?? getMid('MATIC'),
          BNB: getMid('BNB'),
          AVAX: getMid('AVAX'),
          S: getMid('S') ?? getMid('FTM'),
        },
        force,
      }),
    ]);

    const nowScan = Date.now();
    const baseMultiHopOpps = continuousMonitor.getBaseMultiHopOpportunities(sizeUsd);
    const taggedSolana = solanaScan.opportunities.map((o) => ({
      ...o,
      strategy:
        o.strategy ??
        (['USDC', 'USDT', 'DAI', 'FDUSD', 'USDS', 'PYUSD', 'USDE'].includes(
          o.tokenSymbol.toUpperCase()
        )
          ? ('Stablecoin' as const)
          : ('DEX-to-DEX' as const)),
    }));

    const dexMerged: SolanaDexOpportunity[] = [
      ...taggedSolana,
      ...evmScan.opportunities,
      ...baseMultiHopOpps,
    ];

    continuousMonitor.ingestDexOpportunities(dexMerged, nowScan);
    continuousMonitor.evaluateCrossChainRoutes(dexMerged, nowScan);
    continuousMonitor.evaluateCexDexRoutes(nowScan);

    const crossAndCexDex = continuousMonitor.getNonDexStrategyOpportunities(120);
    const allEvaluated: SolanaDexOpportunity[] = [
      ...dexMerged,
      ...crossAndCexDex,
    ];

    const seenRouteIds = new Set<string>();
    const selectedRoutes: SolanaDexOpportunity[] = [];
    for (const r of allEvaluated) {
      if (seenRouteIds.has(r.id)) continue;
      seenRouteIds.add(r.id);
      selectedRoutes.push(r);
    }

    selectedRoutes.sort((a, b) => {
      const aActive = a.monitoringStatus !== 'inactive' ? 1 : 0;
      const bActive = b.monitoringStatus !== 'inactive' ? 1 : 0;
      if (aActive !== bActive) return bActive - aActive;
      return b.netUsd - a.netUsd;
    });

    const activeRoutes = selectedRoutes.filter(
      (r) => r.monitoringStatus !== 'inactive'
    ).length;
    const inactiveRoutes = selectedRoutes.length - activeRoutes;

    const mergedDexes = [
      ...new Set([
        ...(solanaScan.supportedDexes ?? []),
        ...evmScan.dexes,
      ]),
    ];

    let decoratedFinal = selectedRoutes.map((r) =>
      continuousMonitor.decorateDexOpportunity(r, nowScan)
    );
    if (strategyParam && strategyParam !== 'all') {
      decoratedFinal = decoratedFinal.filter((r) => r.strategy === strategyParam);
    }
    if (networkParam && networkParam !== 'all') {
      decoratedFinal = decoratedFinal.filter(
        (r) => (r.network || 'Solana').toLowerCase() === networkParam
      );
    }

    const guardCfg = sharedExecutionGuard.getConfig();
    const { opportunities: intelligentOpportunities, bestOpportunity } =
      arbitrageIntelligence.enrichScannedOpportunities(decoratedFinal, {
        maxBorrowUsd: Math.max(sizeUsd, Math.min(50_000, guardCfg.maxConcurrentExposureUsd)),
        minNetProfitUsd: guardCfg.minNetProfitUsd,
        maxPriceImpactPct,
      });
    arbitrageIntelligence.recordDiscoveryBatch(
      intelligentOpportunities.length,
      intelligentOpportunities.filter((o) => o.monitoringStatus !== 'inactive' && o.netUsd > 0).length,
      nowScan
    );

    const surveillanceCounts = continuousMonitor.getSummaryCounts();
    const strategyBreakdown: Record<string, number> = {
      ...surveillanceCounts.strategyBreakdown,
    };
    for (const r of selectedRoutes) {
      const s = r.strategy ?? 'DEX-to-DEX';
      if (!strategyBreakdown[s]) {
        strategyBreakdown[s] = selectedRoutes.filter((x) => (x.strategy ?? 'DEX-to-DEX') === s).length;
      }
    }

    const cachedEvmChains = evmFlashEngine.getCachedStatusSync().chains;
    const providerIntegrations = await liquidityProviderRegistry
      .inspectAllProviders({
        force: false,
        solanaTokens: solanaScan.tokens,
        evmTokens: evmScan.tokens,
      })
      .catch(() => liquidityProviderRegistry.getCachedStatuses());

    if (evmFlashEngine.isAuthorized() && evmScan.opportunities.length > 0) {
      void evmFlashEngine.runAutoCycle(evmScan.opportunities);
    }

    const mbStatus = mevBotOrchestrator.getPublicStatus();
    if (mbStatus.botConnected) {
      const qualifyingWebsiteOpps = intelligentOpportunities
        .filter(
          (o) =>
            o.monitoringStatus !== 'inactive' &&
            o.netUsd > 0 &&
            o.atomicCompatible !== false
        )
        .slice(0, 15);
      if (qualifyingWebsiteOpps.length > 0) {
        mevBotOrchestrator.enqueueWebsiteOpportunities(qualifyingWebsiteOpps);
      }
    }

    return {
      ...solanaScan,
      discoveredTokenCount:
        (solanaScan.discoveredTokenCount ?? 0) + evmScan.tokens.length,
      eligibleTokenCount:
        (solanaScan.eligibleTokenCount ?? 0) + evmScan.tokens.length,
      supportedDexes: mergedDexes,
      supportedNetworks: ['Solana', ...evmScan.networks],
      aaveV3Status: cachedEvmChains.map((c) => ({
        chainId: c.chainId,
        label: c.label,
        aavePool: c.aavePool,
        flashLoanPremiumBps: c.aaveFlashPremiumBps ?? null,
        reservesCount: c.aaveReservesCount ?? null,
      })),
      providerIntegrations,
      strategyBreakdown,
      marketCoverage: {
        exchangesCount: liveSnap ? Object.keys(liveSnap.exchangeHealth).length : 12,
        healthyExchangesCount: liveSnap
          ? Object.values(liveSnap.exchangeHealth).filter(Boolean).length
          : 0,
        chainsCount: 1 + evmScan.networks.length,
        cexDiscoveredCoins:
          liveSnap?.discoveredCoinsCount ?? surveillanceCounts.discoveredCoinsCount,
        cexDiscoveredPairs:
          liveSnap?.discoveredPairsCount ?? surveillanceCounts.discoveredPairsCount,
        dexDiscoveredTokens:
          (solanaScan.discoveredTokenCount ?? 0) + evmScan.tokens.length,
      },
      routeStats: {
        totalMonitored: selectedRoutes.length,
        activeRoutes,
        inactiveRoutes,
      },
      surveillance: {
        running: continuousMonitor.getStatus().running,
        ...surveillanceCounts,
      },
      bestOpportunity,
      opportunities: intelligentOpportunities,
    };
  };

  app.get('/api/solana/dex-scan', async (req, res) => {
    try {
      const responsePayload = await executeUnifiedDexScan({
        force: req.query.force === '1',
        strategy: String(req.query.strategy || ''),
        sizeUsd: Number(req.query.size) || 500,
        slipBufferPct: Number(req.query.slipBufferPct) || 0.1,
        priorityMicroLamports: Number(req.query.priorityMicroLamports) || 25_000,
        maxPriceImpactPct: Number(req.query.maxPriceImpactPct) || 2.5,
      });
      res.setHeader('Cache-Control', 'no-store');
      res.json(responsePayload);
    } catch (err) {
      console.error('DEX flash-loan scan error:', err);
      res.status(502).json({ error: 'Flash-loan DEX scanner temporarily unavailable' });
    }
  });

  // --- Mr.Flash Canonical REST Endpoints (/api/opportunities, /api/gas, /api/execute) ---
  app.get('/api/opportunities', async (req, res) => {
    try {
      const minNetUsdParam =
        req.query.minNetUsd !== undefined ? Number(req.query.minNetUsd) : null;
      const limit = Math.max(1, Math.min(250, Number(req.query.limit) || 120));
      const scan = await executeUnifiedDexScan({
        force: req.query.force === '1',
        strategy: String(req.query.strategy || ''),
        network: String(req.query.network || ''),
        sizeUsd: Number(req.query.size) || 500,
        slipBufferPct: Number(req.query.slipBufferPct) || 0.1,
        priorityMicroLamports: Number(req.query.priorityMicroLamports) || 25_000,
        maxPriceImpactPct: Number(req.query.maxPriceImpactPct) || 2.5,
      });
      const guardCfg = sharedExecutionGuard.getConfig();
      const filtered =
        minNetUsdParam !== null && Number.isFinite(minNetUsdParam)
          ? scan.opportunities.filter((o) => o.netUsd >= minNetUsdParam)
          : scan.opportunities;
      const limited = filtered.slice(0, limit);
      res.setHeader('Cache-Control', 'no-store');
      res.json({
        opportunities: limited,
        bestOpportunity: scan.bestOpportunity ?? null,
        count: limited.length,
        totalScanned: scan.opportunities.length,
        activeCount: limited.filter((o) => o.monitoringStatus !== 'inactive').length,
        qualifyingCount: limited.filter(
          (o) =>
            o.monitoringStatus !== 'inactive' &&
            o.isValid &&
            o.canRepayFlashLoan &&
            o.netUsd >= guardCfg.minNetProfitUsd
        ).length,
        riskConfig: guardCfg,
        guardStatus: sharedExecutionGuard.getStatus(),
        at: Date.now(),
      });
    } catch (err) {
      res.status(502).json({
        error:
          err instanceof Error
            ? err.message
            : 'Unable to retrieve live arbitrage opportunities',
      });
    }
  });

  app.get('/api/gas', async (req, res) => {
    try {
      if (req.query.refresh === '1') {
        await evmFlashEngine.getStatus();
      }
      const evmStatus = evmFlashEngine.getCachedStatusSync();
      const guardCfg = sharedExecutionGuard.getConfig();
      res.setHeader('Cache-Control', 'no-store');
      res.json({
        maxGasPriceGwei: Math.min(evmStatus.maxGasPriceGwei, guardCfg.maxGasPriceGwei),
        evm: evmStatus.chains.map((c) => ({
          chainId: c.chainId,
          chainIdNum: c.chainIdNum,
          label: c.label,
          nativeSymbol: c.nativeSymbol,
          gasPriceGwei: c.gasPriceGwei,
          withinCap:
            c.gasPriceGwei !== null
              ? c.gasPriceGwei <= Math.min(evmStatus.maxGasPriceGwei, guardCfg.maxGasPriceGwei)
              : null,
          deployedOnChain: c.deployedOnChain,
          contractAddress: c.contractAddress,
        })),
        solana: {
          rpcConnected: discoveryEngine.isRpcConnected(),
          priorityPresetsMicroLamports: {
            standard: 15_000,
            fast: 35_000,
            turboMev: 100_000,
          },
          configuredPriorityMicroLamports: autoExecutionEngine.getPublicStatusSync().limits.priorityMicroLamports,
        },
        at: Date.now(),
      });
    } catch (err) {
      res.status(502).json({
        error: err instanceof Error ? err.message : 'Unable to query live gas fees',
      });
    }
  });

  app.post('/api/execute', async (req, res) => {
    try {
      const {
        opportunityId,
        mode = 'auto',
        walletAddress,
        sizeUsd,
      } = (req.body ?? {}) as {
        opportunityId?: string;
        mode?: 'auto' | 'simulate' | 'prepare';
        walletAddress?: string;
        sizeUsd?: number;
      };

      const cleanId = typeof opportunityId === 'string' ? opportunityId.trim() : '';
      if (!cleanId) {
        res.status(400).json({ ok: false, error: 'Missing required opportunityId' });
        return;
      }
      if (mode !== 'auto' && mode !== 'simulate' && mode !== 'prepare') {
        res.status(400).json({ ok: false, error: 'Invalid mode (expected auto, simulate, or prepare)' });
        return;
      }

      mevBotOrchestrator.syncRuntimeInfra({ solanaRpcUrl: SOLANA_RPC_URL });
      const guardCfg = sharedExecutionGuard.getConfig();
      const envSnap = executionEnvironmentManager.getSnapshot();

      let opp: SolanaDexOpportunity | undefined = continuousMonitor
        .getStatus({ limit: 500 })
        .routes.map((r) => r.rawDexOpportunity)
        .find((r): r is SolanaDexOpportunity => Boolean(r && r.id === cleanId));

      if (!opp) {
        const fresh = await executeUnifiedDexScan({
          force: false,
          sizeUsd: sizeUsd ? Number(sizeUsd) : 500,
        });
        opp = fresh.opportunities.find((o) => o.id === cleanId);
      }

      if (!opp) {
        res.status(404).json({
          ok: false,
          opportunityId: cleanId,
          error: 'Opportunity not found in active or recent scans; refresh /api/opportunities.',
        });
        return;
      }

      if (
        opp.strategy === 'Cross-Chain' ||
        (opp.network || '').includes('->') ||
        (opp.network || '').includes('→')
      ) {
        res.status(501).json({
          ok: false,
          opportunityId: opp.id,
          pair: opp.pair,
          network: opp.network ?? 'Cross-Chain',
          error: 'Cross-chain atomic flash-loan execution is not implemented and is disabled (HTTP 501).',
        });
        return;
      }

      if (opp.monitoringStatus === 'inactive' || !opp.isValid || opp.canRepayFlashLoan === false) {
        res.status(422).json({
          ok: false,
          opportunityId: opp.id,
          pair: opp.pair,
          network: opp.network ?? 'Solana',
          error:
            opp.inactiveReason ||
            opp.validationErrors?.[0] ||
            'Opportunity is inactive or fails atomic flash-loan repayment verification.',
        });
        return;
      }

      if (mode !== 'simulate' && opp.netUsd < guardCfg.minNetProfitUsd) {
        res.status(422).json({
          ok: false,
          opportunityId: opp.id,
          pair: opp.pair,
          network: opp.network ?? 'Solana',
          netUsd: opp.netUsd,
          minRequiredNetUsd: guardCfg.minNetProfitUsd,
          error: `Net profit $${opp.netUsd.toFixed(2)} is below configured minimum net threshold $${guardCfg.minNetProfitUsd.toFixed(2)}.`,
        });
        return;
      }

      if (opp.evmRoute) {
        const evmStatus = evmFlashEngine.getCachedStatusSync();
        const chainSt = evmStatus.chains.find((c) => c.chainId === opp.evmRoute!.chainId);
        const fromAddr =
          (typeof walletAddress === 'string' && /^0x[a-fA-F0-9]{40}$/.test(walletAddress.trim())
            ? walletAddress.trim()
            : null) ||
          chainSt?.owner ||
          evmStatus.signerAddress;

        if (mode === 'prepare' || mode === 'simulate') {
          try {
            const prepared = await evmFlashEngine.prepareTradeTx({
              chainId: opp.evmRoute.chainId,
              fromAddress: fromAddr,
              providerType: opp.evmRoute.providerType,
              borrowAsset: opp.evmRoute.borrowAsset,
              borrowAmountRaw: opp.evmRoute.borrowAmountRaw,
              minProfitRaw: opp.evmRoute.minProfitRaw,
              deadlineSeconds: 90,
              steps: opp.evmRoute.steps,
            });
            res.json({
              ok: mode === 'prepare' ? true : prepared.simulationPassed,
              mode,
              opportunityId: opp.id,
              pair: opp.pair,
              network: opp.network ?? prepared.chainName,
              netUsd: opp.netUsd,
              prepared,
              simulation: {
                passed: prepared.simulationPassed,
                error: prepared.simulationError,
                estimatedGas: prepared.estimatedGas,
              },
            });
          } catch (err) {
            res.status(422).json({
              ok: false,
              mode,
              opportunityId: opp.id,
              pair: opp.pair,
              network: opp.network ?? opp.evmRoute.chainId,
              error: err instanceof Error ? err.message : 'EVM preparation/simulation failed',
              missingPrerequisites: [
                !chainSt?.deployedOnChain || !chainSt.contractAddress
                  ? `Deploy FlashLoanArbitrageExecutor contract on ${opp.network ?? opp.evmRoute.chainId}`
                  : 'Verify signer allowlist and on-chain simulation conditions',
              ],
            });
          }
          return;
        }

        // Live atomic execution path (mode === 'auto')
        if (workerMode === 'website_only') {
          res.status(409).json({
            ok: false,
            mode,
            opportunityId: opp.id,
            error: 'Server-side execution is delegated to the 24/7 background worker while WORKER_MODE=website_only. Use mode="prepare" to sign directly with your connected wallet.',
          });
          return;
        }
        if (envSnap.isSimulationOnly) {
          res.status(422).json({
            ok: false,
            mode,
            opportunityId: opp.id,
            error: 'Execution blocked while environment mode is SIMULATION DRY-RUN. Switch to mainnet or testnet first.',
          });
          return;
        }

        const websitePayload = mevBotOrchestrator.issueWebsiteOpportunity(opp);
        const botStatus = mevBotOrchestrator.getPublicStatus();
        const botBackend = botStatus.components.find((c) => c.id === 'mev_bot_backend');
        if (botStatus.botConnected && botBackend?.status === 'connected' && !botStatus.emergencyStopped) {
          const report = await mevBotOrchestrator.dispatchWebsiteOpportunity(opp);
          if (!report) {
            res.status(422).json({
              ok: false,
              mode,
              pathway: 'external_mev_bot',
              opportunityId: opp.id,
              payloadNonce: websitePayload.sourceNonce,
              error: 'MEV Bot dispatch skipped or duplicate execution already in flight.',
            });
            return;
          }
          res.status(report.status === 'confirmed' ? 200 : 422).json({
            ok: report.status === 'confirmed',
            mode,
            pathway: 'external_mev_bot',
            opportunityId: opp.id,
            payloadNonce: websitePayload.sourceNonce,
            report,
            error: report.failureReason ?? undefined,
          });
          return;
        }

        const missing: string[] = [];
        if (!chainSt?.deployedOnChain || !chainSt.contractAddress) {
          missing.push(`Deploy FlashLoanArbitrageExecutor contract on ${opp.network ?? opp.evmRoute.chainId}`);
        }
        if (!evmFlashEngine.isAuthorized()) {
          missing.push('Authorize EVM autonomous execution signer (/api/evm/flash-engine/authorize or resume)');
        }
        if ((chainSt?.signerNativeBalance ?? 0) < 0.0005) {
          missing.push(
            `Fund EVM signer ${evmStatus.signerAddress} with native gas on ${opp.network ?? opp.evmRoute.chainId}`
          );
        }
        if (missing.length > 0) {
          res.status(422).json({
            ok: false,
            mode,
            opportunityId: opp.id,
            pair: opp.pair,
            network: opp.network ?? opp.evmRoute.chainId,
            error: missing[0],
            missingPrerequisites: missing,
          });
          return;
        }

        try {
          const startedAt = Date.now();
          const minProfitUsdScale = Math.max(0.01, Math.min(guardCfg.minNetProfitUsd, opp.netUsd * 0.85));
          const borrowDecimals = opp.evmRoute.borrowDecimals ?? 6;
          const borrowUnitsFloat = Number(opp.evmRoute.borrowAmountRaw) / 10 ** borrowDecimals;
          const usdPerBorrowUnit =
            (opp.sizeUsd ?? 0) > 0 && borrowUnitsFloat > 0 ? opp.sizeUsd / borrowUnitsFloat : 1;
          const minProfitTokens =
            borrowDecimals === 6 ? minProfitUsdScale : minProfitUsdScale / Math.max(usdPerBorrowUnit, 0.01);
          const minProfitRaw = BigInt(
            Math.max(1, Math.round(minProfitTokens * 10 ** borrowDecimals))
          );
          const execRes = await evmFlashEngine.executeFlashArbitrageOnChain({
            chainId: opp.evmRoute.chainId,
            providerType: opp.evmRoute.providerType,
            borrowAsset: opp.evmRoute.borrowAsset,
            borrowAmountRaw: BigInt(opp.evmRoute.borrowAmountRaw),
            minProfitRaw,
            deadlineSeconds: 90,
            simulateOnly: false,
            steps: opp.evmRoute.steps.map((s) => ({
              dexKind: s.dexKind,
              router: s.router,
              tokenIn: s.tokenIn,
              tokenOut: s.tokenOut,
              amountIn: BigInt(s.amountInRaw),
              minAmountOut: BigInt(s.minAmountOutRaw),
              uniV3Fee: s.uniV3Fee,
              curveI: s.curveI,
              curveJ: s.curveJ,
              balancerPoolId: s.balancerPoolId,
            })),
          });
          const explorerBase = chainSt?.explorerUrl || '';
          const explorerUrl = explorerBase && execRes.txHash ? `${explorerBase}/tx/${execRes.txHash}` : null;
          const report = mevBotOrchestrator.recordExternalExecutionReport({
            id: opp.id,
            opportunityId: opp.id,
            status: 'confirmed',
            network: opp.network ?? opp.evmRoute.chainId,
            pair: opp.pair,
            sourceDex: opp.buyDex,
            destinationDex: opp.sellDex,
            txHash: execRes.txHash,
            explorerUrl,
            borrowedAmountUsd: opp.sizeUsd,
            repaymentAmountUsd: Number((opp.sizeUsd + execRes.flashFeeUsd).toFixed(4)),
            actualGasFeesUsd: execRes.gasPaidUsd,
            mevTipUsd: 0,
            expectedNetProfitUsd: opp.netUsd,
            realizedNetProfitUsd: execRes.realizedProfitUsd,
            flashLoanRepaid: true,
            receiptVerified: true,
            failureReason: null,
            validatedAt: startedAt,
            submittedAt: startedAt,
            settledAt: Date.now(),
            at: Date.now(),
          });
          res.json({
            ok: true,
            mode,
            pathway: 'evm_flash_executor',
            opportunityId: opp.id,
            txHash: execRes.txHash,
            blockNumber: execRes.blockNumber,
            gasUsed: execRes.gasUsed,
            explorerUrl,
            report,
          });
        } catch (err) {
          res.status(422).json({
            ok: false,
            mode,
            opportunityId: opp.id,
            error: err instanceof Error ? err.message : 'EVM atomic flash execution failed',
          });
        }
        return;
      }

      // Solana / cross-venue opportunity
      const solStatus = autoExecutionEngine.getPublicStatusSync();
      if (mode !== 'auto') {
        res.status(422).json({
          ok: false,
          mode,
          opportunityId: opp.id,
          pair: opp.pair,
          network: opp.network ?? 'Solana',
          error: 'For Solana atomic V0 simulation & user-wallet signing, POST /api/solana/build-flash-arb with walletAddress, tokenMint, buyDex, sellDex.',
        });
        return;
      }
      if (workerMode === 'website_only') {
        res.status(409).json({
          ok: false,
          mode,
          opportunityId: opp.id,
          error: 'Server-side Solana execution is delegated to the 24/7 background worker while WORKER_MODE=website_only. Use client-wallet atomic signing instead.',
        });
        return;
      }
      if (envSnap.isSimulationOnly) {
        res.status(422).json({
          ok: false,
          mode,
          opportunityId: opp.id,
          error: 'Execution blocked while environment mode is SIMULATION DRY-RUN.',
        });
        return;
      }

      const solMissing: string[] = [];
      if (!solStatus.authorized) {
        solMissing.push('Resume/authorize Solana autonomous signer (/api/solana/auto-signer/resume)');
      }
      if ((solStatus.signerSolBalance ?? 0) < solStatus.minRequiredSol) {
        solMissing.push(
          `Fund Solana execution signer ${solStatus.signerPubkey} with >= ${solStatus.minRequiredSol} SOL`
        );
      }
      if (!solStatus.designatedWallet) {
        solMissing.push('Set designated Solana profit wallet (/api/solana/auto-signer/set-recipient)');
      }
      if (solMissing.length > 0) {
        res.status(422).json({
          ok: false,
          mode,
          opportunityId: opp.id,
          pair: opp.pair,
          network: opp.network ?? 'Solana',
          error: solMissing[0],
          missingPrerequisites: solMissing,
        });
        return;
      }

      mevBotOrchestrator.issueWebsiteOpportunity(opp);
      const startedAt = Date.now();
      await autoExecutionEngine.runCycle();
      const updatedSolStatus = autoExecutionEngine.getPublicStatusSync();
      const matchedEv = updatedSolStatus.events?.find(
        (e) => e.t >= startedAt - 1500 && e.kind === 'onchain' && e.pair === opp!.pair
      );
      if (matchedEv?.signature && matchedEv.txStatus === 'confirmed') {
        res.json({
          ok: true,
          mode,
          pathway: 'solana_flash_executor',
          opportunityId: opp.id,
          txHash: matchedEv.signature,
          explorerUrl: matchedEv.explorerUrl ?? null,
          netProfitUsd: matchedEv.pnl ?? opp.netUsd,
        });
        return;
      }
      res.status(422).json({
        ok: false,
        mode,
        opportunityId: opp.id,
        error:
          updatedSolStatus.lastError ||
          matchedEv?.failureReason ||
          'Solana execution cycle did not confirm an on-chain swap.',
      });
    } catch (err) {
      res.status(500).json({
        ok: false,
        error: err instanceof Error ? err.message : 'Execution endpoint error',
      });
    }
  });

  // --- Real On-Chain Wallet Balances (SOL + USDC) ---
  app.get('/api/solana/balances', async (req, res) => {
    try {
      const address = String(req.query.address || '').trim();
      if (!address) {
        res.status(400).json({ error: 'Missing wallet address' });
        return;
      }
      const pubkey = new PublicKey(address);
      const usdcAta = await deriveAta(pubkey, USDC_MINT);
      const [lamports, ataInfo] = await discoveryEngine.withRpcFailover((c) =>
        Promise.all([
          c.getBalance(pubkey, 'confirmed'),
          c.getAccountInfo(usdcAta, 'confirmed'),
        ])
      );

      let usdcBalance = 0;
      if (ataInfo?.data && ataInfo.data.length >= 72) {
        const rawUsdc = Buffer.from(ataInfo.data).readBigUInt64LE(64);
        usdcBalance = Number(rawUsdc) / 10 ** USDC_DECIMALS;
      }

      res.setHeader('Cache-Control', 'no-store');
      res.json({
        address,
        solBalance: Number(lamports) / 1e9,
        usdcBalance,
        at: Date.now(),
      });
    } catch (err) {
      console.error('Balance lookup failed:', err);
      res.status(400).json({ error: 'Invalid Solana address or RPC busy' });
    }
  });

  // --- Real On-Chain Wallet Transaction History ---
  app.get('/api/solana/tx-history', async (req, res) => {
    try {
      const address = String(req.query.address || '').trim();
      if (!address) {
        res.status(400).json({ error: 'Missing wallet address' });
        return;
      }
      const pubkey = new PublicKey(address);
      const sigs = await discoveryEngine.withRpcFailover((c) =>
        c.getSignaturesForAddress(pubkey, {
          limit: 8,
        })
      );

      res.setHeader('Cache-Control', 'no-store');
      res.json({
        address,
        transactions: sigs.map((s) => ({
          signature: s.signature,
          slot: Number(s.slot),
          blockTime: s.blockTime ? Number(s.blockTime) * 1000 : null,
          ok: s.err === null,
          confirmationStatus: s.confirmationStatus ?? 'confirmed',
          memo: s.memo ?? null,
        })),
      });
    } catch (err) {
      console.error('Tx history lookup failed:', err);
      res.status(502).json({ error: 'Unable to query wallet history' });
    }
  });

  // --- Build & Pre-Simulate Real Atomic Flash-Loan V0 Transaction ---
  app.post('/api/solana/build-flash-arb', async (req, res) => {
    try {
      const {
        walletAddress,
        tokenSymbol,
        tokenMint,
        buyDex,
        sellDex,
        amountUsd = 500,
        slippageBps = 25,
        priorityMicroLamports = 25_000,
      } = req.body as {
        walletAddress?: string;
        tokenSymbol?: string;
        tokenMint?: string;
        buyDex?: string;
        sellDex?: string;
        amountUsd?: number;
        slippageBps?: number;
        priorityMicroLamports?: number;
      };

      if (!walletAddress || !tokenMint || !buyDex || !sellDex) {
        res.status(400).json({ error: 'Missing required trade parameters' });
        return;
      }

      const safeAmountUsd = Math.max(10, Math.min(50_000, Number(amountUsd)));
      const userPubkey = new PublicKey(walletAddress);
      const targetMint = new PublicKey(tokenMint);

      // Verify Solend Main Pool flash-loan liquidity availability
      const availableReserveUsdc = discoveryEngine.getReserveAvailableUsdc();
      if (safeAmountUsd > availableReserveUsdc * 0.85) {
        res.status(422).json({
          error: `Requested flash loan ($${safeAmountUsd}) exceeds available Solend USDC liquidity ($${Math.round(availableReserveUsdc)})`,
        });
        return;
      }

      // Verify on-chain SPL Mint & Token-2022 security state + exact decimals
      const mintSecurityMap = await discoveryEngine.batchVerifySplMints([
        USDC_MINT_STR,
        tokenMint,
      ]);
      const usdcMintSec = mintSecurityMap.get(USDC_MINT_STR);
      const targetMintSec = mintSecurityMap.get(tokenMint);

      if (!usdcMintSec || usdcMintSec.decimals !== DEFAULT_USDC_DECIMALS) {
        throw new Error('Failed to verify on-chain USDC SPL Mint');
      }
      if (!targetMintSec) {
        res.status(422).json({
          error: `Target mint ${tokenMint} failed on-chain SPL Mint verification`,
        });
        return;
      }
      if (
        targetMintSec.nonTransferable ||
        targetMintSec.permanentDelegate ||
        targetMintSec.transferHook ||
        targetMintSec.defaultFrozen ||
        targetMintSec.transferFeeBps > 100
      ) {
        res.status(422).json({
          error: `Target token ${tokenSymbol ?? tokenMint} rejected by on-chain Token-2022 security guard`,
        });
        return;
      }

      const usdcDecimals = usdcMintSec.decimals;
      const verifiedTokenDecimals = targetMintSec.decimals;
      const targetTokenProgramPubkey = new PublicKey(targetMintSec.programId);

      const borrowRawStr = uiToRaw(safeAmountUsd, usdcDecimals);
      const borrowBaseUnits = BigInt(borrowRawStr);
      const safeSlippageBps = Math.max(5, Math.min(200, Number(slippageBps) || 25));

      // 1. Fresh Live Leg 1 Quote (USDC -> Target Token on Buy DEX)
      const buyQuoteRes = await discoveryEngine.fetchExecutableJupiterQuote({
        inputMint: USDC_MINT_STR,
        outputMint: tokenMint,
        amount: borrowRawStr,
        slippageBps: safeSlippageBps,
        dexName: buyDex,
        bypassCache: true,
      });

      if (!buyQuoteRes) {
        res.status(422).json({
          error: `No valid executable ${buyDex} quote found for ${tokenSymbol ?? tokenMint}`,
        });
        return;
      }

      // 2. Fresh Live Leg 2 Quote (Target Token -> USDC on Sell DEX using EXACT Leg 1 output amount)
      const leg1OutRaw = buyQuoteRes.quote.outAmount;
      const sellQuoteRes = await discoveryEngine.fetchExecutableJupiterQuote({
        inputMint: tokenMint,
        outputMint: USDC_MINT_STR,
        amount: leg1OutRaw,
        slippageBps: safeSlippageBps,
        dexName: sellDex,
        bypassCache: true,
      });

      if (!sellQuoteRes) {
        res.status(422).json({
          error: `No valid executable ${sellDex} return quote found`,
        });
        return;
      }

      const safePriorityMicroLamports = Math.round(
        Number(priorityMicroLamports) || 25_000
      );
      const solQuote = await discoveryEngine.fetchExecutableJupiterQuote({
        inputMint: 'So11111111111111111111111111111111111111112',
        outputMint: USDC_MINT_STR,
        amount: '1000000000',
        slippageBps: 50,
        dexName: 'Jupiter',
      });
      const solPriceUsd = solQuote
        ? Number(solQuote.quote.outAmount) / 10 ** usdcDecimals
        : 0;
      if (!Number.isFinite(solPriceUsd) || solPriceUsd <= 0) {
        res.status(502).json({
          error: 'Live SOL/USDC Jupiter price quote unavailable for accurate fee pricing',
        });
        return;
      }
      const baseNetworkFeeSol = 0.000005;
      const baseNetworkFeeUsd = baseNetworkFeeSol * solPriceUsd;
      const priorityFeeSol = (600_000 * safePriorityMicroLamports) / 1e15;
      const priorityFeeUsd = priorityFeeSol * solPriceUsd;

      const calc = calculateArbitrageOutcome({
        flashLoanPrincipalUsd: safeAmountUsd,
        flashLoanFeePct: SOLEND_FLASH_FEE_PCT,
        networkFeeUsd: baseNetworkFeeUsd,
        priorityFeeUsd,
        additionalCostsUsd: 0,
        maxPriceImpactPct: 2.5,
        tokenMint,
        tokenDecimals: verifiedTokenDecimals,
        usdcMint: USDC_MINT_STR,
        usdcDecimals,
        buyQuote: toExecutableSwapQuote(
          buyDex,
          buyQuoteRes.quote,
          buyQuoteRes.timestampMs
        ),
        sellQuote: toExecutableSwapQuote(
          sellDex,
          sellQuoteRes.quote,
          sellQuoteRes.timestampMs
        ),
        nowMs: Date.now(),
        maxQuoteAgeMs: DEFAULT_MAX_QUOTE_AGE_MS,
      });

      if (!calc.isValid) {
        res.status(422).json({
          error: `Quote validation failed: ${calc.validationErrors.join('; ')}`,
        });
        return;
      }

      // 3. Request swap instructions for both legs (wrapAndUnwrapSol=false keeps wSOL in ATA between legs!)
      const [ixRes1, ixRes2] = (await Promise.all([
        postJupiterSwapInstructions({
          quoteResponse: buyQuoteRes.quote,
          userPublicKey: userPubkey.toBase58(),
          wrapAndUnwrapSol: false,
        }),
        postJupiterSwapInstructions({
          quoteResponse: sellQuoteRes.quote,
          userPublicKey: userPubkey.toBase58(),
          wrapAndUnwrapSol: false,
        }),
      ])) as Array<{
        setupInstructions?: JupiterRawInstruction[];
        swapInstruction?: JupiterRawInstruction;
        addressLookupTableAddresses?: string[];
      }>;

      if (!ixRes1.swapInstruction || !ixRes2.swapInstruction) {
        res
          .status(422)
          .json({ error: 'Unable to assemble atomic swap instructions' });
        return;
      }

      const [userUsdcAta, userTargetAta] = await Promise.all([
        deriveAta(userPubkey, USDC_MINT, TOKEN_PROGRAM_ID),
        deriveAta(userPubkey, targetMint, targetTokenProgramPubkey),
      ]);

      const COMPUTE_BUDGET_PID = 'ComputeBudget111111111111111111111111111111';
      const setupIxs: TransactionInstruction[] = [
        ...(ixRes1.setupInstructions ?? []),
        ...(ixRes2.setupInstructions ?? []),
      ]
        .filter((ix) => ix.programId !== COMPUTE_BUDGET_PID)
        .map(deserializeJupiterIx);

      // Pre-instructions: Compute Budget + Idempotent ATA creation + Jupiter setupInstructions
      const preIxs: TransactionInstruction[] = [
        ComputeBudgetProgram.setComputeUnitLimit({ units: 600_000 }),
        ComputeBudgetProgram.setComputeUnitPrice({
          microLamports: safePriorityMicroLamports,
        }),
        createIdempotentAtaInstruction(
          userPubkey,
          userUsdcAta,
          userPubkey,
          USDC_MINT,
          TOKEN_PROGRAM_ID
        ),
        createIdempotentAtaInstruction(
          userPubkey,
          userTargetAta,
          userPubkey,
          targetMint,
          targetTokenProgramPubkey
        ),
        ...setupIxs,
      ];

      const borrowInstructionIndex = preIxs.length;

      // Solend Instruction 19: FlashBorrowReserveLiquidity
      const borrowData = Buffer.alloc(9);
      borrowData.writeUInt8(19, 0);
      borrowData.writeBigUInt64LE(borrowBaseUnits, 1);

      const flashBorrowIx = new TransactionInstruction({
        programId: SOLEND_PROGRAM_ID,
        keys: [
          { pubkey: SOLEND_USDC_SUPPLY, isSigner: false, isWritable: true },
          { pubkey: userUsdcAta, isSigner: false, isWritable: true },
          { pubkey: SOLEND_USDC_RESERVE, isSigner: false, isWritable: true },
          { pubkey: SOLEND_MAIN_MARKET, isSigner: false, isWritable: false },
          { pubkey: SOLEND_MAIN_AUTHORITY, isSigner: false, isWritable: false },
          {
            pubkey: SYSVAR_INSTRUCTIONS_PUBKEY,
            isSigner: false,
            isWritable: false,
          },
          { pubkey: TOKEN_PROGRAM_ID, isSigner: false, isWritable: false },
        ],
        data: borrowData,
      });

      // Solend Instruction 20: FlashRepayReserveLiquidity
      const repayData = Buffer.alloc(10);
      repayData.writeUInt8(20, 0);
      repayData.writeBigUInt64LE(borrowBaseUnits, 1);
      repayData.writeUInt8(borrowInstructionIndex, 9);

      const flashRepayIx = new TransactionInstruction({
        programId: SOLEND_PROGRAM_ID,
        keys: [
          { pubkey: userUsdcAta, isSigner: false, isWritable: true },
          { pubkey: SOLEND_USDC_SUPPLY, isSigner: false, isWritable: true },
          {
            pubkey: SOLEND_USDC_FEE_RECEIVER,
            isSigner: false,
            isWritable: true,
          },
          { pubkey: userUsdcAta, isSigner: false, isWritable: true },
          { pubkey: SOLEND_USDC_RESERVE, isSigner: false, isWritable: true },
          { pubkey: SOLEND_MAIN_MARKET, isSigner: false, isWritable: false },
          { pubkey: userPubkey, isSigner: true, isWritable: false },
          {
            pubkey: SYSVAR_INSTRUCTIONS_PUBKEY,
            isSigner: false,
            isWritable: false,
          },
          { pubkey: TOKEN_PROGRAM_ID, isSigner: false, isWritable: false },
        ],
        data: repayData,
      });

      const allIxs: TransactionInstruction[] = [
        ...preIxs,
        flashBorrowIx,
        deserializeJupiterIx(ixRes1.swapInstruction),
        deserializeJupiterIx(ixRes2.swapInstruction),
        flashRepayIx,
      ];

      // Resolve Address Lookup Tables for V0 compression
      const altAddresses = [
        ...new Set([
          ...(ixRes1.addressLookupTableAddresses ?? []),
          ...(ixRes2.addressLookupTableAddresses ?? []),
        ]),
      ];

      const altAccounts: AddressLookupTableAccount[] = [];
      await Promise.all(
        altAddresses.map(async (addr) => {
          try {
            const lookup = await discoveryEngine.withRpcFailover((c) =>
              c.getAddressLookupTable(new PublicKey(addr))
            );
            if (lookup.value) {
              altAccounts.push(lookup.value);
            }
          } catch {
            // ignore unavailable ALT
          }
        })
      );

      const [{ blockhash, lastValidBlockHeight }, walletSolLamports, usdcAtaInfo, targetAtaInfo] =
        await discoveryEngine.withRpcFailover((c) =>
          Promise.all([
            c.getLatestBlockhash('confirmed'),
            c.getBalance(userPubkey, 'confirmed').catch(() => null),
            c.getAccountInfo(userUsdcAta, 'confirmed').catch(() => null),
            c.getAccountInfo(userTargetAta, 'confirmed').catch(() => null),
          ])
        );

      const messageV0 = new TransactionMessage({
        payerKey: userPubkey,
        recentBlockhash: blockhash,
        instructions: allIxs,
      }).compileToV0Message(altAccounts);

      const versionedTx = new VersionedTransaction(messageV0);
      const serialized = versionedTx.serialize();

      if (serialized.length > 1232) {
        res.status(422).json({
          error: `Compiled V0 transaction (${serialized.length} bytes) exceeds Solana 1232-byte packet limit. Try a major pair like SOL/USDC or JUP/USDC.`,
        });
        return;
      }

      // Run real on-chain pre-flight simulation (sigVerify: false)
      const simResult = await discoveryEngine.withRpcFailover((c) =>
        c.simulateTransaction(versionedTx, {
          sigVerify: false,
          commitment: 'confirmed',
        })
      );

      const estimatedTxFeeSol = baseNetworkFeeSol + priorityFeeSol;
      const estimatedAtaRentSol =
        (usdcAtaInfo === null ? 0.00203928 : 0) + (targetAtaInfo === null ? 0.00203928 : 0);
      const requiredSolTotal = Number((estimatedTxFeeSol + estimatedAtaRentSol).toFixed(6));
      const walletSolBalance =
        typeof walletSolLamports === 'number'
          ? Number((walletSolLamports / 1e9).toFixed(6))
          : null;
      const hasSufficientGas =
        walletSolBalance !== null ? walletSolBalance >= requiredSolTotal : true;
      const gasShortfallSol =
        walletSolBalance !== null && walletSolBalance < requiredSolTotal
          ? Number((requiredSolTotal - walletSolBalance).toFixed(6))
          : 0;
      const solAutoStatus = autoExecutionEngine.getPublicStatusSync();
      const backendSignerHasSufficientGas =
        typeof solAutoStatus.signerSolBalance === 'number' &&
        solAutoStatus.signerSolBalance >= Math.max(requiredSolTotal, solAutoStatus.minRequiredSol);

      res.json({
        transactionBase64: Buffer.from(serialized).toString('base64'),
        txByteLength: serialized.length,
        blockhash,
        lastValidBlockHeight: Number(lastValidBlockHeight),
        quoteSummary: {
          tokenSymbol: tokenSymbol ?? 'TOKEN',
          tokenMint,
          tokenDecimals: verifiedTokenDecimals,
          buyDex,
          sellDex,
          borrowUsdc: calc.flashLoanPrincipalUsd,
          leg1OutTokens: calc.tokensReceived,
          leg1OutRaw: calc.tokensReceivedRaw,
          leg2OutUsdc: calc.finalUsdcReceived,
          leg2OutRaw: calc.finalUsdcReceivedRaw,
          buyPriceUsd: calc.buyPriceUsd,
          sellPriceUsd: calc.sellPriceUsd,
          grossProfitUsd: calc.grossProfitUsd,
          grossProfitPct: calc.grossProfitPct,
          swapCostsUsd: calc.swapCostsUsd,
          flashFeeUsdc: calc.flashLoanFeeUsd,
          flashFeePct: SOLEND_FLASH_FEE_PCT,
          baseNetworkFeeSol,
          baseNetworkFeeUsd,
          priorityFeeSol,
          priorityFeeUsd,
          additionalCostsUsd: calc.additionalCostsUsd,
          totalExternalCostsUsd: calc.totalExternalCostsUsd,
          expectedNetUsd: calc.netProfitUsd,
          expectedNetPct: calc.netProfitPct,
          canRepayFlashLoan: calc.canRepayFlashLoan,
          landingProbPct: estimateLandingProbability(
            calc.netProfitPct,
            100_000,
            safeAmountUsd,
            safePriorityMicroLamports
          ),
        },
        simulation: {
          passed: simResult.value.err === null,
          error: simResult.value.err
            ? JSON.stringify(simResult.value.err)
            : null,
          unitsConsumed:
            simResult.value.unitsConsumed !== undefined &&
            simResult.value.unitsConsumed !== null
              ? Number(simResult.value.unitsConsumed)
              : null,
          logs: (simResult.value.logs ?? []).slice(-10),
        },
        gasCheck: {
          network: 'Solana Mainnet-Beta',
          nativeSymbol: 'SOL',
          walletAddress,
          walletSolBalance,
          estimatedTxFeeSol,
          estimatedAtaRentSol,
          requiredSolTotal,
          estimatedGasCostUsd: Number(((estimatedTxFeeSol + estimatedAtaRentSol) * solPriceUsd).toFixed(4)),
          hasSufficientGas,
          gasShortfallSol,
          backendSignerAddress: solAutoStatus.signerPubkey || null,
          backendSignerSolBalance: solAutoStatus.signerSolBalance ?? null,
          backendSignerHasSufficientGas,
        },
      });
    } catch (err) {
      console.error('Failed to build flash arb tx:', err);
      res.status(500).json({
        error:
          err instanceof Error
            ? err.message
            : 'Failed to build flash-loan transaction',
      });
    }
  });

  // --- Broadcast Signed V0 Transaction ---
  app.post('/api/solana/broadcast', async (req, res) => {
    try {
      const { signedTxBase64, skipPreflight = false } = req.body as {
        signedTxBase64?: string;
        skipPreflight?: boolean;
      };
      if (!signedTxBase64) {
        res.status(400).json({ error: 'Missing signedTxBase64' });
        return;
      }
      const rawTx = Buffer.from(signedTxBase64, 'base64');
      const signature = await discoveryEngine.withRpcFailover((c) =>
        c.sendRawTransaction(rawTx, {
          skipPreflight: Boolean(skipPreflight),
          maxRetries: 3n,
        })
      );

      res.json({ signature, submittedAt: Date.now() });
    } catch (err) {
      console.error('Broadcast error:', err);
      res.status(400).json({
        error:
          err instanceof Error ? err.message : 'Transaction broadcast failed',
      });
    }
  });

  // --- Poll Transaction Confirmation Status ---
  app.get('/api/solana/tx-status', async (req, res) => {
    try {
      const signature = String(req.query.signature || '').trim();
      const walletAddress = String(req.query.walletAddress || '').trim();
      if (!signature) {
        res.status(400).json({ error: 'Missing signature' });
        return;
      }
      const statusRes = await discoveryEngine.withRpcFailover((c) =>
        c.getSignatureStatuses([signature], { searchTransactionHistory: true })
      );
      const st = statusRes.value[0];

      let actualUsdcDelta: number | null = null;
      let actualFeeSol: number | null = null;
      let actualNetUsd: number | null = null;
      let flashLoanRepaid: boolean | null = st ? !st.err : null;

      if (
        st &&
        !st.err &&
        (st.confirmationStatus === 'confirmed' ||
          st.confirmationStatus === 'finalized')
      ) {
        try {
          const parsedTx = await discoveryEngine.withRpcFailover((c) =>
            c.getTransaction(signature, {
              maxSupportedTransactionVersion: 0,
              commitment: 'confirmed',
            })
          );
          if (parsedTx?.meta) {
            flashLoanRepaid = parsedTx.meta.err === null;
            const feeLamports = Number(parsedTx.meta.fee ?? 0);
            actualFeeSol = feeLamports / 1e9;
            if (walletAddress) {
              const pre = (parsedTx.meta.preTokenBalances ?? []).filter(
                (b) => b.mint === USDC_MINT_STR && b.owner === walletAddress
              );
              const post = (parsedTx.meta.postTokenBalances ?? []).filter(
                (b) => b.mint === USDC_MINT_STR && b.owner === walletAddress
              );
              const preSum = pre.reduce(
                (acc, b) => acc + Number(b.uiTokenAmount?.uiAmountString ?? 0),
                0
              );
              const postSum = post.reduce(
                (acc, b) => acc + Number(b.uiTokenAmount?.uiAmountString ?? 0),
                0
              );
              actualUsdcDelta = postSum - preSum;
              const solBook = continuousMonitor.getMarketSnapshot()?.books?.Binance?.['SOLUSDT'];
              const liveSolBookMid =
                solBook && solBook.bid > 0 && solBook.ask > 0
                  ? (solBook.bid + solBook.ask) / 2
                  : 0;
              const solPriceHint = Number(req.query.solPriceUsd ?? 0) || liveSolBookMid;
              actualNetUsd =
                solPriceHint > 0 ? actualUsdcDelta - actualFeeSol * solPriceHint : null;
            }
          }
        } catch {
          // Ignore RPC tx indexing delay; fall back to signature status
        }
      }

      res.setHeader('Cache-Control', 'no-store');
      res.json({
        signature,
        found: Boolean(st),
        confirmationStatus: st?.confirmationStatus ?? null,
        err: st?.err ? JSON.stringify(st.err) : null,
        slot:
          st?.slot !== undefined && st?.slot !== null ? Number(st.slot) : null,
        flashLoanRepaid,
        actualUsdcDelta,
        actualFeeSol,
        actualNetUsd,
      });
    } catch {
      res.status(502).json({ error: 'Unable to check signature status' });
    }
  });

  // --- Vite Dev / Static Prod Serving ---
  if (process.env.NODE_ENV !== 'production') {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.resolve(__dirname, 'dist');
    app.use(express.static(distPath));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  const portArgIndex = process.argv.indexOf('--port');
  const cliPort =
    portArgIndex !== -1 ? Number(process.argv[portArgIndex + 1]) : null;
  const port =
    (cliPort && Number.isFinite(cliPort) && cliPort > 0 ? cliPort : null) ||
    (process.env.DEFAULT_APP_PORT
      ? Number(process.env.DEFAULT_APP_PORT)
      : null) ||
    (process.env.APP_PORT ? Number(process.env.APP_PORT) : null) ||
    (process.env.PORT && process.env.PORT !== '8080'
      ? Number(process.env.PORT)
      : null) ||
    3000;

  const server = app.listen(port, '0.0.0.0', () => {
    console.log(`FlashArb Scout server listening on http://0.0.0.0:${port}`);
  });

  // Real-Time WebSocket Trade Monitoring Stream (/ws/trade-stream) alongside SSE fallback
  const wss = new WebSocketServer({ noServer: true });
  const broadcastWs = (type: string, data: unknown) => {
    if (wss.clients.size === 0) return;
    const msg = JSON.stringify({ type, data, at: Date.now() });
    for (const client of wss.clients) {
      if (client.readyState === WebSocket.OPEN) {
        client.send(msg);
      }
    }
  };

  discoveryEngine.events.on('slot', (p) => broadcastWs('slot', p));
  discoveryEngine.events.on('reserve', (p) => broadcastWs('reserve', p));
  autoExecutionEngine.events.on('event', (p) => broadcastWs('auto-exec', p));
  autoExecutionEngine.events.on('status', (p) => broadcastWs('auto-status', p));
  evmFlashEngine.events.on('event', (p) => broadcastWs('evm-exec', p));
  evmFlashEngine.events.on('status', (p) => broadcastWs('evm-status', p));
  continuousMonitor.events.on('surveillance', (p) => broadcastWs('surveillance', p));
  continuousMonitor.events.on('transition', (p) => broadcastWs('route-transition', p));
  connectionManager.events.on('updated', (p) => broadcastWs('connection-updated', p));
  mexcSpotEngine.events.on('status', (p) => broadcastWs('mexc-status', p));
  mexcSpotEngine.events.on('execution', (p) => broadcastWs('mexc-exec', p));
  mevRelayEngine.events.on('status', (p) => broadcastWs('mev-status', p));
  mevBotOrchestrator.events.on('status', (p) => broadcastWs('mev-bot-status', p));
  mevBotOrchestrator.events.on('report', (p) => broadcastWs('mev-bot-report', p));
  arbitrageIntelligence.events.on('alert', (p) => broadcastWs('alert', p));
  workerHeartbeatRegistry.events.on('status', (p) => broadcastWs('worker-status', p));

  wss.on('connection', (ws) => {
    ws.send(
      JSON.stringify({
        type: 'ready',
        data: {
          slot: discoveryEngine.getLatestSlot(),
          reserveAvailableUsdc: discoveryEngine.getReserveAvailableUsdc(),
          autoSignerStatus: autoExecutionEngine.getPublicStatusSync(),
          evmFlashEngineStatus: evmFlashEngine.getCachedStatusSync(),
          surveillance: continuousMonitor.getSummaryCounts(),
          mexcStatus: mexcSpotEngine.getStatus(),
          mevBotStatus: mevBotOrchestrator.getPublicStatus(),
          workerStatus: workerHeartbeatRegistry.getStatusSnapshot(),
          hourlyAnalytics: arbitrageIntelligence.getPerformanceAnalytics(
            'hourly',
            executionEnvironmentManager.getMode()
          ),
          bestOpportunity: arbitrageIntelligence.getBestOpportunity(),
          alerts: arbitrageIntelligence.getAlerts(15),
          at: Date.now(),
        },
        at: Date.now(),
      })
    );
    const pingTimer = setInterval(() => {
      if (ws.readyState === WebSocket.OPEN) {
        ws.ping();
      }
    }, 20_000);
    ws.on('close', () => clearInterval(pingTimer));
    ws.on('error', () => clearInterval(pingTimer));
  });

  server.on('upgrade', (request, socket, head) => {
    try {
      const reqUrl = new URL(request.url || '/', 'http://localhost');
      if (reqUrl.pathname === '/ws/trade-stream') {
        wss.handleUpgrade(request, socket, head, (ws) => {
          wss.emit('connection', ws, request);
        });
      }
    } catch {
      socket.destroy();
    }
  });

  server.on('error', (err: NodeJS.ErrnoException) => {
    if (err.code === 'EADDRINUSE') {
      console.error(
        `Port ${port} is already in use. Please ensure port ${port} is free.`
      );
    } else {
      console.error('Server error:', err);
    }
  });

  const handleShutdown = () => {
    if (integratedHeartbeatTimer) {
      clearInterval(integratedHeartbeatTimer);
      integratedHeartbeatTimer = null;
    }
    rpcHealthMonitor.stop();
    autoExecutionEngine.stopBackgroundLoop();
    baseSwapScanner.stop();
    continuousMonitor.stop();
    persistentWorkerStore.saveAll();
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 2_000).unref?.();
  };
  process.once('SIGINT', handleShutdown);
  process.once('SIGTERM', handleShutdown);
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
