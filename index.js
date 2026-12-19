try {
  require('dotenv').config();
} catch (_) {}

const axios = require('axios');
const http = require('http');

// ==========================================
// 1. Configuration & Constants
// ==========================================
const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const TELEGRAM_CHAT_ID = process.env.TELEGRAM_CHAT_ID;
const SOLANA_RPC_URL = process.env.SOLANA_RPC_URL;

if (!TELEGRAM_BOT_TOKEN || !TELEGRAM_CHAT_ID || !SOLANA_RPC_URL) {
  console.error(
    '❌ Error: Missing required environment variables: TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, SOLANA_RPC_URL'
  );
  process.exit(1);
}

const PORT = process.env.PORT || 10000;
const SOL_MINT = 'So11111111111111111111111111111111111111112';
const DEXSCREENER_USER_AGENT = 'Mozilla/5.0 (Solana-Alpha-Scanner)';

// Free APIs
const DEXSCREENER_BOOSTS_URL = 'https://api.dexscreener.com/token-boosts/latest/v1';
const DEXSCREENER_PROFILES_URL = 'https://api.dexscreener.com/token-profiles/latest/v1';
const DEXSCREENER_SEARCH_PUMP_URL = 'https://api.dexscreener.com/latest/dex/search?q=pump';
const DEXSCREENER_TOKENS_URL = 'https://api.dexscreener.com/latest/dex/tokens';
const RUGCHECK_BASE_URL = 'https://api.rugcheck.xyz/v1/tokens';

// Gate 1: Golden Filter (Age 14m - 28m)
const DISCOVERY_INTERVAL_MS = 90 * 1000;          // 90s interval to prevent DexScreener 429
const GATE1_MIN_AGE_MINUTES = 14;                 // Min age: 14 minutes
const GATE1_MAX_AGE_MINUTES = 28;                 // Max age: 28 minutes
const GATE1_MIN_H1_BUYS = 150;                    // >= 150 buys in 1h
const GATE1_MIN_H1_VOLUME_USD = 35000;            // > $35,000 volume in 1h
const GATE1_MIN_LIQUIDITY_USD = 7000;             // >= $7,000 liquidity (general DEX)
const GATE1_MIN_PUMPFUN_LIQ_USD = 3500;           // >= $3,500 liquidity (still on Pump.fun)

// Gate 2: Security & Alpha Score Thresholds
const MIN_LP_LOCKED_PCT = 90;                     // >= 90% LP locked/burned for migrated pools
const MAX_TOP10_PERCENT = 27;                     // Top 10 <= 27%
const MAX_TOP1_PERCENT = 5;                       // Top 1 whale <= 5%
const MAX_DEV_HOLDING_PERCENT = 5;                // Dev holding <= 5%
const MAX_SNIPERS_PLUS_BUNDLES = 6;               // Auto-reject if Snipers + Bundles > 6
const MIN_ALPHA_SCORE = 75;                       // Minimum Alpha Score to alert
const POST_ALERT_COOLDOWN_MS = 10 * 60 * 1000;    // 10-minute cooldown after alert

// Chainstack RPC Rate Limiter (Max 4 RPS)
const RPC_MAX_RPS = 4;
const RPC_MIN_INTERVAL_MS = 260;

// DexScreener Anti-429 Guard
const DEX_MIN_CALL_SPACING_MS = 2000;
const DEX_429_COOLDOWN_MS = 90 * 1000;
const DEXSCREENER_MAX_BATCH = 30;                 // Max 30 addresses in 1 single HTTP request

// Multiplier Tracker Settings (90s via DexScreener)
const MULTIPLIER_LEVELS = [1.5, 2, 3, 5, 8, 10, 15, 20, 50];
const MULTIPLIER_CHECK_INTERVAL_MS = 90 * 1000;
const MULTIPLIER_TRACK_DURATION_MS = 3 * 60 * 60 * 1000; // 3 hours

// Cache & Cleanup Settings
const REJECT_COOLDOWN_MS = 15 * 60 * 1000;
const CLEANUP_INTERVAL_MS = 10 * 60 * 1000;

// Known DEX Programs & LP Authorities (for Holder Exclusion)
const PUMP_PROGRAM_ID = '6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P';
const PUMPSWAP_PROGRAM_ID = 'pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA';
const RAYDIUM_V4_PROGRAM_ID = '675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8';
const RAYDIUM_CPMM_PROGRAM_ID = 'CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C';

const KNOWN_DEX_PROGRAMS = new Set([
  PUMP_PROGRAM_ID,
  PUMPSWAP_PROGRAM_ID,
  RAYDIUM_V4_PROGRAM_ID,
  RAYDIUM_CPMM_PROGRAM_ID,
  'CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK',
  'LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj',
  'LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo',
  'Eo7WjKq67rjJQSZxS6z3YkapzY3eMj6Xy8X5EQVn5UaB',
]);

const KNOWN_LP_AUTHORITIES = new Set([
  '5Q544fKrFoe6tsEbD7S8EmxGTJYAKtTVhAW5Q5pge4j1',
  '39azUYFWPz3VHgKCf3VChUwbpURdCHRxjWVowf5jUJjg',
]);

// Known KOL Wallets (Updatable)
const KNOWN_KOLS = new Map([
  ['suqh5sHtr8HyJ7q8scBimULPkPpA557prMG47xCHQfK', 'Cupsey'],
  ['DNfuF1L62WWyW3pNakVkyGGFzVVhj4Yr52jSmdTyeBHm', 'Gake'],
  ['CyaE1VxvBrahnPWkqm5VsdCvyS2QmNht2UFrKJHga54o', 'Cented'],
  ['4Be9CvxqHW6BYiRAxW9Q3xu1ycTMWaL5z8NX4HR3ha7t', 'Mitch'],
  ['3h65MmPZksoKKySyEjn86n2k5k36hU7p4u7X67rQ38yN', 'Ansem'],
  ['AVAZvHLR2PcWpDf8BXY4rVxNHYRBytycHkcB5z5QNXYm', 'Frank'],
]);

// In-Memory State
const alertedTokens = new Set();
const rejectedTokensCache = new Map();            // mint -> rejectedAt timestamp
const trackedTokens = new Map();                  // mint -> { messageId, symbol, initialMC, initialPriceUsd, alertTime, lastMultiplier }

let isSleeping = false;
let sleepUntil = 0;
let sleepTimer = null;

let isScanningDexScreener = false;
let isCheckingMultipliers = false;

// DexScreener Serialized Pacing & 429 Guard
let lastDexCallAt = 0;
let dexRateLimitUntil = 0;
let dexRequestLock = Promise.resolve();

// Chainstack RPC Queue State
const rpcQueue = [];
let isProcessingRpcQueue = false;
let lastRpcDispatchAt = 0;
let rpcRateLimitCooldownUntil = 0;
const recentRpcTimestamps = [];

// ==========================================
// 2. Helper Functions
// ==========================================
function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function getSleepRemainingMinutes() {
  if (!isSleeping || sleepUntil <= Date.now()) return 0;
  return Number(((sleepUntil - Date.now()) / 60000).toFixed(1));
}

function escapeHtml(text) {
  try {
    if (text === null || text === undefined) return '';
    return String(text)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  } catch (err) {
    return '';
  }
}

function formatUsd(amount) {
  try {
    if (!Number.isFinite(amount) || amount <= 0) return '$0';
    if (amount >= 1_000_000) return `$${(amount / 1_000_000).toFixed(2)}M`;
    if (amount >= 1_000) return `$${(amount / 1_000).toFixed(1)}K`;
    return `$${amount.toFixed(0)}`;
  } catch (err) {
    return '$0';
  }
}

function formatMultiplierMc(amount) {
  try {
    if (!Number.isFinite(amount) || amount <= 0) return '0';
    if (amount >= 1_000_000) return `${(amount / 1_000_000).toFixed(1)}M`;
    if (amount >= 1_000) return `${(amount / 1_000).toFixed(1)}K`;
    return `${amount.toFixed(0)}`;
  } catch (err) {
    return '0';
  }
}

function formatElapsedTime(alertTime) {
  try {
    const totalMinutes = Math.max(0, Math.floor((Date.now() - alertTime) / 60000));
    const hours = Math.floor(totalMinutes / 60);
    const minutes = totalMinutes % 60;
    if (hours > 0) {
      return `${hours}h:${minutes}m`;
    }
    return `${minutes}m`;
  } catch (err) {
    return '0m';
  }
}

// ==========================================
// 3. Cooldown Control (10 Minutes After Alert)
// ==========================================
function activateCooldown() {
  try {
    if (isSleeping) return;

    isSleeping = true;
    sleepUntil = Date.now() + POST_ALERT_COOLDOWN_MS;

    while (rpcQueue.length > 0) {
      const item = rpcQueue.shift();
      if (item && typeof item.resolve === 'function') {
        item.resolve(null);
      }
    }

    if (sleepTimer) {
      clearTimeout(sleepTimer);
    }

    console.log(
      `😴 10-minute cooldown activated. DexScreener discovery & Chainstack RPC paused; multiplier tracker remains active.`
    );

    sleepTimer = setTimeout(() => {
      try {
        isSleeping = false;
        sleepUntil = 0;
        sleepTimer = null;
        console.log('🔥 10-minute cooldown ended! Resuming Golden Filter scanning...');
      } catch (err) {
        console.error('⚠️ Error waking up from cooldown:', err.message);
      }
    }, POST_ALERT_COOLDOWN_MS);
  } catch (err) {
    console.error('⚠️ Error in activateCooldown:', err.message);
  }
}

// ==========================================
// 4. Chainstack HTTPS RPC Rate Limiter (Max 4 RPS, Version 1)
// ==========================================
async function executeChainstackRpc(method, params) {
  try {
    if (isSleeping) return null;

    const response = await axios.post(
      SOLANA_RPC_URL,
      {
        jsonrpc: '2.0',
        id: `${method}-${Date.now()}`,
        method,
        params,
      },
      {
        headers: { 'Content-Type': 'application/json' },
        timeout: 8000,
      }
    );

    if (response.data?.error) {
      throw new Error(response.data.error.message || 'Chainstack RPC Error');
    }
    return response.data?.result;
  } catch (err) {
    if (err.response?.status === 429) {
      rpcRateLimitCooldownUntil = Date.now() + 2500;
      console.error(`⚠️ Chainstack RPC 429 on ${method}. Pausing queue for 2.5s...`);
    } else {
      console.error(`⚠️ Chainstack RPC failed (${method}):`, err.message);
    }
    return null;
  }
}

async function processRpcQueue() {
  if (isProcessingRpcQueue) return;
  isProcessingRpcQueue = true;

  try {
    while (rpcQueue.length > 0) {
      if (isSleeping) {
        const item = rpcQueue.shift();
        if (item) item.resolve(null);
        continue;
      }

      const now = Date.now();

      while (recentRpcTimestamps.length > 0 && now - recentRpcTimestamps[0] >= 1000) {
        recentRpcTimestamps.shift();
      }

      let waitMs = 0;

      if (rpcRateLimitCooldownUntil > now) {
        waitMs = Math.max(waitMs, rpcRateLimitCooldownUntil - now);
      }

      const elapsedSinceLast = now - lastRpcDispatchAt;
      if (elapsedSinceLast < RPC_MIN_INTERVAL_MS) {
        waitMs = Math.max(waitMs, RPC_MIN_INTERVAL_MS - elapsedSinceLast);
      }

      if (recentRpcTimestamps.length >= RPC_MAX_RPS) {
        const windowResetWait = 1000 - (now - recentRpcTimestamps[0]) + 15;
        waitMs = Math.max(waitMs, windowResetWait);
      }

      if (waitMs > 0) {
        await sleep(waitMs);
        continue;
      }

      const item = rpcQueue.shift();
      if (!item) continue;

      if (isSleeping) {
        item.resolve(null);
        continue;
      }

      const dispatchTime = Date.now();
      lastRpcDispatchAt = dispatchTime;
      recentRpcTimestamps.push(dispatchTime);

      executeChainstackRpc(item.method, item.params)
        .then(item.resolve)
        .catch(() => item.resolve(null));
    }
  } catch (err) {
    console.error('⚠️ Error in Chainstack RPC queue:', err.message);
  } finally {
    isProcessingRpcQueue = false;
    if (rpcQueue.length > 0) {
      processRpcQueue();
    }
  }
}

function chainstackRpcCall(method, params) {
  return new Promise((resolve) => {
    try {
      if (isSleeping) {
        resolve(null);
        return;
      }
      rpcQueue.push({ method, params, resolve });
      processRpcQueue();
    } catch (err) {
      console.error(`⚠️ Error enqueuing Chainstack RPC (${method}):`, err.message);
      resolve(null);
    }
  });
}

async function fetchTxV1(signature) {
  return chainstackRpcCall('getTransaction', [
    signature,
    { encoding: 'jsonParsed', maxSupportedTransactionVersion: 1, commitment: 'confirmed' },
  ]);
}

// ==========================================
// 5. DexScreener Discovery (Boosts + Profiles + Organic Search) & Single-Batch Fetch
// ==========================================
function dexScreenerGet(url) {
  const run = async () => {
    try {
      const now = Date.now();
      if (now < dexRateLimitUntil) {
        const waitSec = Math.ceil((dexRateLimitUntil - now) / 1000);
        console.log(`⏳ Skipping DexScreener call (429 cooldown: ${waitSec}s left)`);
        return null;
      }

      const elapsed = now - lastDexCallAt;
      if (elapsed < DEX_MIN_CALL_SPACING_MS) {
        await sleep(DEX_MIN_CALL_SPACING_MS - elapsed);
      }

      if (Date.now() < dexRateLimitUntil) {
        return null;
      }

      lastDexCallAt = Date.now();
      const response = await axios.get(url, {
        headers: {
          'User-Agent': DEXSCREENER_USER_AGENT,
          Accept: 'application/json',
        },
        timeout: 8000,
      });

      return response.data;
    } catch (err) {
      if (err.response?.status === 429) {
        dexRateLimitUntil = Date.now() + DEX_429_COOLDOWN_MS;
        console.warn(
          `⚠️ DexScreener 429 Too Many Requests. Cooling down for ${DEX_429_COOLDOWN_MS / 1000}s...`
        );
      } else {
        console.error('⚠️ DexScreener request failed:', err.message);
      }
      return null;
    }
  };

  const next = dexRequestLock.then(run, run);
  dexRequestLock = next.catch(() => null);
  return next;
}

function mergeSolanaPairsIntoMap(pairs, targetMap) {
  if (!Array.isArray(pairs)) return;

  for (const pair of pairs) {
    if (String(pair?.chainId || '').toLowerCase() !== 'solana') continue;
    const mint = pair?.baseToken?.address;
    if (!mint) continue;

    const liquidityUsd = Number(pair?.liquidity?.usd) || 0;
    const volumeH1 = Number(pair?.volume?.h1) || 0;
    const existing = targetMap.get(mint);

    if (
      !existing ||
      liquidityUsd > existing.liquidityUsd ||
      (liquidityUsd === existing.liquidityUsd && volumeH1 > existing.volumeH1)
    ) {
      targetMap.set(mint, {
        mint,
        pairAddress: pair.pairAddress || '',
        dexId: String(pair.dexId || '').toLowerCase(),
        name: pair?.baseToken?.name || 'Unknown',
        symbol: pair?.baseToken?.symbol || 'UNKNOWN',
        priceUsd: Number(pair.priceUsd) || 0,
        marketCapUsd: Number(pair.marketCap) || Number(pair.fdv) || 0,
        liquidityUsd,
        volumeH1,
        buysH1: Number(pair?.txns?.h1?.buys) || 0,
        sellsH1: Number(pair?.txns?.h1?.sells) || 0,
        pairCreatedAt: Number(pair.pairCreatedAt) || 0,
      });
    }
  }
}

// Single HTTP request for up to 30 mints (NO loop)
async function fetchDexScreenerPairsBatch(mints) {
  const bestPairsByMint = new Map();
  try {
    if (!Array.isArray(mints) || mints.length === 0) return bestPairsByMint;

    const batch = [...new Set(mints.filter(Boolean))].slice(0, DEXSCREENER_MAX_BATCH);
    if (batch.length === 0) return bestPairsByMint;

    const data = await dexScreenerGet(`${DEXSCREENER_TOKENS_URL}/${batch.join(',')}`);
    mergeSolanaPairsIntoMap(data?.pairs, bestPairsByMint);
  } catch (err) {
    console.error('⚠️ Error in fetchDexScreenerPairsBatch:', err.message);
  }
  return bestPairsByMint;
}

async function discoverAndBatchSolanaPairs() {
  const allPairsMap = new Map();

  try {
    const boostsData = await dexScreenerGet(DEXSCREENER_BOOSTS_URL);
    const profilesData = await dexScreenerGet(DEXSCREENER_PROFILES_URL);
    const organicSearchData = await dexScreenerGet(DEXSCREENER_SEARCH_PUMP_URL);

    const now = Date.now();
    const isEligibleForBatch = (mint) => {
      if (!mint || alertedTokens.has(mint)) return false;
      const rejectedAt = rejectedTokensCache.get(mint);
      if (rejectedAt && now - rejectedAt < REJECT_COOLDOWN_MS) return false;
      return true;
    };

    const priorityMints = new Set(); // Boosts & Profiles mints (lack pair data, need tokens endpoint)
    const addMintsFromList = (list) => {
      if (!Array.isArray(list)) return;
      for (const item of list) {
        if (String(item?.chainId || '').toLowerCase() !== 'solana' || !item?.tokenAddress) continue;
        const mint = String(item.tokenAddress).trim();
        if (isEligibleForBatch(mint)) {
          priorityMints.add(mint);
        }
      }
    };

    addMintsFromList(boostsData);
    addMintsFromList(profilesData);

    // Extract organic Solana pairs from search?q=pump and merge directly
    const organicPairs = Array.isArray(organicSearchData?.pairs) ? organicSearchData.pairs : [];
    mergeSolanaPairsIntoMap(organicPairs, allPairsMap);

    const combinedBatchMints = [...priorityMints];
    for (const pair of organicPairs) {
      if (String(pair?.chainId || '').toLowerCase() !== 'solana') continue;
      const mint = pair?.baseToken?.address;
      if (isEligibleForBatch(mint) && !priorityMints.has(mint)) {
        priorityMints.add(mint);
        combinedBatchMints.push(mint);
      }
    }

    // Fetch up to 30 unique mints in 1 single HTTP request and merge freshest data
    if (combinedBatchMints.length > 0) {
      const batchPairs = await fetchDexScreenerPairsBatch(combinedBatchMints);
      for (const [mint, pairObj] of batchPairs.entries()) {
        allPairsMap.set(mint, pairObj);
      }
    }
  } catch (err) {
    console.error('⚠️ Error in discoverAndBatchSolanaPairs:', err.message);
  }

  return allPairsMap;
}

// ==========================================
// 6. Gate 2: RugCheck + Chainstack Deep On-Chain Analysis
// ==========================================
async function analyzeRugCheckAndAuthorities(candidate) {
  try {
    const mint = candidate.mint;
    const isOnPumpFunCurve =
      candidate.dexId === 'pumpfun' || candidate.dexId === 'pump.fun';

    const [summaryRes, mintAccountRes] = await Promise.all([
      axios
        .get(`${RUGCHECK_BASE_URL}/${mint}/report/summary`, {
          headers: { 'User-Agent': DEXSCREENER_USER_AGENT, Accept: 'application/json' },
          timeout: 8000,
        })
        .catch(() => null),
      chainstackRpcCall('getAccountInfo', [mint, { encoding: 'jsonParsed' }]),
    ]);

    const mintParsed = mintAccountRes?.value?.data?.parsed?.info;
    if (mintParsed) {
      if (mintParsed.mintAuthority !== null && mintParsed.mintAuthority !== undefined) {
        return { passed: false, reason: 'Mint Authority is NOT revoked' };
      }
      if (mintParsed.freezeAuthority !== null && mintParsed.freezeAuthority !== undefined) {
        return { passed: false, reason: 'Freeze Authority is NOT revoked' };
      }
    }

    const summary = summaryRes?.data || {};
    const risks = Array.isArray(summary.risks) ? summary.risks : [];
    const dangerRisk = risks.find((r) => String(r?.level || '').toLowerCase() === 'danger');
    if (dangerRisk) {
      return {
        passed: false,
        reason: `RugCheck danger risk: ${dangerRisk.name || dangerRisk.description || 'Unknown'}`,
      };
    }

    let lpLockedPct =
      summary.lpLockedPct !== undefined && summary.lpLockedPct !== null
        ? Number(summary.lpLockedPct)
        : null;
    let creatorFromRugCheck = null;

    if (!isOnPumpFunCurve && (lpLockedPct === null || !Number.isFinite(lpLockedPct))) {
      try {
        const fullRes = await axios.get(`${RUGCHECK_BASE_URL}/${mint}/report`, {
          headers: { 'User-Agent': DEXSCREENER_USER_AGENT, Accept: 'application/json' },
          timeout: 8000,
        });
        const full = fullRes?.data || {};
        creatorFromRugCheck = full.creator || null;

        if (Array.isArray(full.risks)) {
          const fullDanger = full.risks.find((r) => String(r?.level || '').toLowerCase() === 'danger');
          if (fullDanger) {
            return {
              passed: false,
              reason: `RugCheck danger risk: ${fullDanger.name || 'Unknown'}`,
            };
          }
        }
        if (Array.isArray(full.markets)) {
          const lockMarket = full.markets.find((m) => m?.lp && Number.isFinite(Number(m.lp.lpLockedPct)));
          if (lockMarket) lpLockedPct = Number(lockMarket.lp.lpLockedPct);
        }
      } catch (_) {}
    }

    if (!isOnPumpFunCurve) {
      if (lpLockedPct === null || !Number.isFinite(lpLockedPct) || lpLockedPct < MIN_LP_LOCKED_PCT) {
        return {
          passed: false,
          reason: `LP lock/burn too low (${lpLockedPct !== null ? lpLockedPct.toFixed(1) : 'N/A'}% < ${MIN_LP_LOCKED_PCT}%)`,
        };
      }
    }

    const lpStatusLabel = isOnPumpFunCurve
      ? 'Pump.fun 🔒'
      : `Locked 🔒 (${lpLockedPct.toFixed(0)}%)`;

    return {
      passed: true,
      isOnPumpFunCurve,
      lpLockedPct: lpLockedPct ?? 100,
      lpStatusLabel,
      creatorFromRugCheck,
    };
  } catch (err) {
    return { passed: false, reason: `RugCheck error: ${err.message}` };
  }
}

async function analyzeTopHolders(candidate) {
  try {
    const [largestResult, supplyResult] = await Promise.all([
      chainstackRpcCall('getTokenLargestAccounts', [candidate.mint]),
      chainstackRpcCall('getTokenSupply', [candidate.mint]),
    ]);

    const accounts = largestResult?.value;
    if (!Array.isArray(accounts) || accounts.length === 0) {
      return { passed: false, reason: 'Unable to fetch token largest accounts' };
    }

    const totalSupply = Number(supplyResult?.value?.uiAmount) || 1_000_000_000;
    const candidateAccounts = accounts.slice(0, 20);
    const tokenAccountAddresses = candidateAccounts.map((acc) => acc.address);

    const tokenAccountsInfo = await chainstackRpcCall('getMultipleAccounts', [
      tokenAccountAddresses,
      { encoding: 'jsonParsed' },
    ]);

    const parsedInfos = tokenAccountsInfo?.value || [];
    const ownerAddresses = [];
    const accountOwnersMap = new Map();

    for (let i = 0; i < candidateAccounts.length; i++) {
      const ataAddress = candidateAccounts[i].address;
      const ownerWallet = parsedInfos[i]?.data?.parsed?.info?.owner || null;
      accountOwnersMap.set(ataAddress, ownerWallet);
      if (ownerWallet) ownerAddresses.push(ownerWallet);
    }

    const uniqueOwners = [...new Set(ownerAddresses)];
    const ownerProgramMap = new Map();

    if (uniqueOwners.length > 0) {
      const ownersMeta = await chainstackRpcCall('getMultipleAccounts', [
        uniqueOwners,
        { encoding: 'base64', dataSlice: { offset: 0, length: 0 } },
      ]);
      const metaValues = ownersMeta?.value || [];
      for (let i = 0; i < uniqueOwners.length; i++) {
        ownerProgramMap.set(uniqueOwners[i], metaValues[i]?.owner || null);
      }
    }

    const realHolders = [];
    for (const acc of candidateAccounts) {
      const uiAmount = Number(acc.uiAmount) || 0;
      if (uiAmount <= 0) continue;

      const ataAddress = acc.address;
      const walletOwner = accountOwnersMap.get(ataAddress);
      const walletProgramOwner = walletOwner ? ownerProgramMap.get(walletOwner) : null;

      const isLiquidityOrDexPool =
        (candidate.pairAddress &&
          (ataAddress === candidate.pairAddress || walletOwner === candidate.pairAddress)) ||
        (walletOwner && KNOWN_LP_AUTHORITIES.has(walletOwner)) ||
        (walletProgramOwner && KNOWN_DEX_PROGRAMS.has(walletProgramOwner));

      if (isLiquidityOrDexPool) continue;

      realHolders.push({
        address: walletOwner || ataAddress,
        percent: (uiAmount / totalSupply) * 100,
      });
    }

    const top1Pct = realHolders.length > 0 ? realHolders[0].percent : 0;
    const top10Pct = realHolders.slice(0, 10).reduce((s, h) => s + h.percent, 0);

    if (top10Pct > MAX_TOP10_PERCENT) {
      return {
        passed: false,
        reason: `Top 10 holders too high (${top10Pct.toFixed(2)}% > ${MAX_TOP10_PERCENT}%)`,
      };
    }

    if (top1Pct > MAX_TOP1_PERCENT) {
      return {
        passed: false,
        reason: `Top 1 wallet too concentrated (${top1Pct.toFixed(2)}% > ${MAX_TOP1_PERCENT}%)`,
      };
    }

    return {
      passed: true,
      top1Pct,
      top10Pct,
      totalSupply,
    };
  } catch (err) {
    return { passed: false, reason: `Holders analysis error: ${err.message}` };
  }
}

async function fetchEarliestTokenContext(mint, fallbackCreator) {
  const result = {
    dev: fallbackCreator || null,
    launchTimeMs: 0,
    earliestBuySigs: [],
  };

  try {
    let before = undefined;
    let allFetched = [];

    for (let page = 0; page < 5; page++) {
      const params = before ? [mint, { limit: 1000, before }] : [mint, { limit: 1000 }];
      const sigs = await chainstackRpcCall('getSignaturesForAddress', params);
      if (!Array.isArray(sigs) || sigs.length === 0) break;

      allFetched = allFetched.concat(sigs);
      if (sigs.length < 1000) break;
      before = sigs[sigs.length - 1].signature;
    }

    if (allFetched.length === 0) return result;

    const chronological = allFetched.filter((s) => s && !s.err && s.signature).reverse();
    if (chronological.length === 0) return result;

    const launchEntry = chronological[0];
    result.launchTimeMs = launchEntry.blockTime ? launchEntry.blockTime * 1000 : Date.now();

    if (!result.dev) {
      const launchTx = await fetchTxV1(launchEntry.signature);
      if (launchTx) {
        const accountKeys = launchTx.transaction?.message?.accountKeys || [];
        let signerIdx = accountKeys.findIndex((k) => typeof k === 'object' && k.signer);
        if (signerIdx === -1) signerIdx = 0;
        const signerEntry = accountKeys[signerIdx];
        result.dev = typeof signerEntry === 'string' ? signerEntry : signerEntry?.pubkey || null;
      }
    }

    result.earliestBuySigs = chronological.slice(0, 20);
  } catch (err) {
    console.error(`⚠️ Error in fetchEarliestTokenContext (${mint}):`, err.message);
  }

  return result;
}

async function analyzeDevWallet(mint, dev, totalSupply) {
  const res = {
    passed: true,
    reason: '',
    devStatus: 'Unknown',
    devHoldingPct: 0,
    historyLabel: 'Clean ✅',
    isSerialRugger: false,
    fundedWallets: new Set(),
  };

  try {
    if (!dev) {
      res.devStatus = 'Renounced / N/A';
      return res;
    }

    const [devAccountsRes, devSigsRes] = await Promise.all([
      chainstackRpcCall('getTokenAccountsByOwner', [
        dev,
        { mint },
        { encoding: 'jsonParsed' },
      ]),
      chainstackRpcCall('getSignaturesForAddress', [dev, { limit: 15 }]),
    ]);

    let devTokensHeld = 0;
    for (const acc of devAccountsRes?.value || []) {
      devTokensHeld += Number(acc?.account?.data?.parsed?.info?.tokenAmount?.uiAmount) || 0;
    }

    res.devHoldingPct = totalSupply > 0 ? (devTokensHeld / totalSupply) * 100 : 0;

    if (res.devHoldingPct > MAX_DEV_HOLDING_PERCENT) {
      return {
        ...res,
        passed: false,
        reason: `Dev holds too much (${res.devHoldingPct.toFixed(2)}% > ${MAX_DEV_HOLDING_PERCENT}%)`,
      };
    }

    res.devStatus =
      res.devHoldingPct < 0.05
        ? 'Sold ✅'
        : `Holding ${res.devHoldingPct.toFixed(2)}% (<=${MAX_DEV_HOLDING_PERCENT}% ✅)`;

    const sigs = Array.isArray(devSigsRes) ? devSigsRes.slice(0, 6) : [];
    const txs = await Promise.all(
      sigs.filter((s) => s && !s.err && s.signature).map((s) => fetchTxV1(s.signature))
    );

    const createdMints = new Set();
    for (const tx of txs) {
      if (!tx || tx.meta?.err) continue;

      const logLines = tx.meta?.logMessages || [];
      const isCreateTx = logLines.some(
        (l) => typeof l === 'string' && (l.includes('Instruction: Create') || l.includes('Instruction: InitializeMint'))
      );

      if (isCreateTx) {
        for (const b of tx.meta?.postTokenBalances || []) {
          if (b.mint && b.mint !== mint && b.mint !== SOL_MINT) {
            createdMints.add(b.mint);
          }
        }
      }

      const accountKeys = (tx.transaction?.message?.accountKeys || []).map((k) =>
        typeof k === 'string' ? k : k.pubkey
      );
      const devIdx = accountKeys.indexOf(dev);
      if (devIdx !== -1) {
        const preDev = tx.meta?.preBalances?.[devIdx] || 0;
        const postDev = tx.meta?.postBalances?.[devIdx] || 0;
        if (preDev > postDev) {
          for (let idx = 0; idx < accountKeys.length; idx++) {
            if (idx === devIdx) continue;
            const receiver = accountKeys[idx];
            if (!receiver || KNOWN_DEX_PROGRAMS.has(receiver)) continue;
            const preBal = tx.meta?.preBalances?.[idx] || 0;
            const postBal = tx.meta?.postBalances?.[idx] || 0;
            if (postBal - preBal >= 0.05 * 1e9) {
              res.fundedWallets.add(receiver);
            }
          }
        }
      }
    }

    if (createdMints.size >= 3) {
      return {
        ...res,
        passed: false,
        isSerialRugger: true,
        historyLabel: `Serial Deployer (${createdMints.size}) ⚠️`,
        reason: `Dev has dirty serial deployer history (${createdMints.size} recent launches)`,
      };
    }

    res.historyLabel =
      createdMints.size > 0 ? `Clean (${createdMints.size} prior)` : 'Clean ✅';
  } catch (err) {
    console.error(`⚠️ Error in analyzeDevWallet (${mint}):`, err.message);
  }

  return res;
}

async function analyzeFirst15Buys(mint, dev, launchTimeMs, earliestSigs, devFundedWallets) {
  const summary = {
    snipersCount: 0,
    bundledWalletsCount: 0,
    insidersCount: 0,
    kolHits: [],
    holdCount: 0,
    soldPartCount: 0,
    soldCount: 0,
    analyzedBuys: 0,
  };

  try {
    if (!Array.isArray(earliestSigs) || earliestSigs.length === 0) return summary;

    const txList = await Promise.all(
      earliestSigs.map((s) => fetchTxV1(s.signature))
    );

    const slotMap = new Map();
    const earlyBuyerMap = new Map();
    const sniperWallets = new Set();
    const insiderWallets = new Set();
    const kolSet = new Set();

    let buyTxCount = 0;

    for (const tx of txList) {
      if (!tx || tx.meta?.err) continue;
      if (buyTxCount >= 15) break;

      const slot = tx.slot || 0;
      const blockTimeMs = tx.blockTime ? tx.blockTime * 1000 : launchTimeMs;

      const accountKeys = tx.transaction?.message?.accountKeys || [];
      let signerIdx = accountKeys.findIndex((k) => typeof k === 'object' && k.signer);
      if (signerIdx === -1) signerIdx = 0;
      const signerEntry = accountKeys[signerIdx];
      const buyer = typeof signerEntry === 'string' ? signerEntry : signerEntry?.pubkey || null;
      if (!buyer) continue;

      let preAmt = 0;
      let postAmt = 0;
      for (const p of tx.meta?.preTokenBalances || []) {
        if (p.mint === mint && p.owner === buyer) {
          preAmt += Number(p?.uiTokenAmount?.uiAmount) || 0;
        }
      }
      for (const p of tx.meta?.postTokenBalances || []) {
        if (p.mint === mint && p.owner === buyer) {
          postAmt += Number(p?.uiTokenAmount?.uiAmount) || 0;
        }
      }

      const boughtTokens = Math.max(0, postAmt - preAmt);
      if (boughtTokens <= 0) continue;

      buyTxCount++;

      if (buyer !== dev) {
        if (slot > 0) {
          if (!slotMap.has(slot)) slotMap.set(slot, new Set());
          slotMap.get(slot).add(buyer);
        }

        if (launchTimeMs > 0 && blockTimeMs - launchTimeMs <= 2000) {
          sniperWallets.add(buyer);
        }

        if (devFundedWallets.has(buyer)) {
          insiderWallets.add(buyer);
        }

        if (KNOWN_KOLS.has(buyer)) {
          kolSet.add(KNOWN_KOLS.get(buyer));
        }

        const prev = earlyBuyerMap.get(buyer) || { boughtTokens: 0 };
        prev.boughtTokens += boughtTokens;
        earlyBuyerMap.set(buyer, prev);
      }
    }

    summary.analyzedBuys = buyTxCount;

    const bundledWallets = new Set();
    for (const walletsInSlot of slotMap.values()) {
      if (walletsInSlot.size >= 2) {
        for (const w of walletsInSlot) bundledWallets.add(w);
      }
    }

    const topEarlyBuyers = [...earlyBuyerMap.entries()]
      .sort((a, b) => b[1].boughtTokens - a[1].boughtTokens)
      .slice(0, 5);

    if (dev && topEarlyBuyers.length > 0) {
      await Promise.all(
        topEarlyBuyers.slice(0, 3).map(async ([buyerWallet]) => {
          if (insiderWallets.has(buyerWallet)) return;
          const sigs = await chainstackRpcCall('getSignaturesForAddress', [buyerWallet, { limit: 4 }]);
          if (!Array.isArray(sigs) || sigs.length === 0) return;
          const oldestSig = sigs[sigs.length - 1];
          if (!oldestSig?.signature) return;
          const fundingTx = await fetchTxV1(oldestSig.signature);
          if (!fundingTx) return;
          const keys = (fundingTx.transaction?.message?.accountKeys || []).map((k) =>
            typeof k === 'string' ? k : k.pubkey
          );
          if (keys.includes(dev)) {
            insiderWallets.add(buyerWallet);
          }
        })
      );
    }

    await Promise.all(
      topEarlyBuyers.map(async ([buyerWallet, info]) => {
        const balRes = await chainstackRpcCall('getTokenAccountsByOwner', [
          buyerWallet,
          { mint },
          { encoding: 'jsonParsed' },
        ]);
        let currentBalance = 0;
        for (const acc of balRes?.value || []) {
          currentBalance += Number(acc?.account?.data?.parsed?.info?.tokenAmount?.uiAmount) || 0;
        }

        if (currentBalance >= info.boughtTokens * 0.8) {
          summary.holdCount++;
        } else if (currentBalance > info.boughtTokens * 0.05) {
          summary.soldPartCount++;
        } else {
          summary.soldCount++;
        }
      })
    );

    summary.snipersCount = sniperWallets.size;
    summary.bundledWalletsCount = bundledWallets.size;
    summary.insidersCount = insiderWallets.size;
    summary.kolHits = [...kolSet];
  } catch (err) {
    console.error(`⚠️ Error in analyzeFirst15Buys (${mint}):`, err.message);
  }

  return summary;
}

// ==========================================
// 7. Strict Alpha Score Calculator (Base 50, 0-100)
// ==========================================
function calculateAlphaScore({ candidate, holders, dev, early }) {
  let score = 50; // Base score = 50

  // 1. Positive indicators (Max +50)
  const totalTxs = Math.max(1, candidate.buysH1 + candidate.sellsH1);
  const buyRatioPct = (candidate.buysH1 / totalTxs) * 100;

  if (candidate.buysH1 >= 1000) score += 10;
  else if (candidate.buysH1 >= 800) score += 6;
  else if (candidate.buysH1 >= 600) score += 3;

  if (buyRatioPct >= 65) score += 4;
  else if (buyRatioPct >= 58) score += 2;

  if (candidate.liquidityUsd > 12000) score += 8;
  else if (candidate.liquidityUsd >= 10000) score += 5;
  else score += 3;

  if (candidate.volumeH1 >= 120000) score += 4;
  else if (candidate.volumeH1 >= 80000) score += 2;

  score += Math.min(10, early.holdCount * 3);
  if (early.holdCount >= 2 && early.soldCount <= 1) score += 2;

  if (dev.devHoldingPct < 0.05) score += 7;
  else if (dev.devHoldingPct < 1) score += 4;
  else if (dev.devHoldingPct <= 5) score += 2;

  if (holders.top10Pct <= 16) score += 3;
  else if (holders.top10Pct <= 22) score += 2;

  if (holders.top1Pct <= 2.2) score += 2;
  else if (holders.top1Pct <= 3.5) score += 1;

  // 2. Penalties for Snipers, Bundles & Insiders
  score -= early.snipersCount * 7;
  score -= early.bundledWalletsCount * 7;
  score -= early.insidersCount * 6;

  return Math.min(100, Math.max(0, Math.round(score)));
}

// ==========================================
// 8. Telegram Alert & 90s DexScreener Multiplier Tracker
// ==========================================
async function sendTelegramAlphaAlert({ candidate, alphaScore, security, holders, dev, early }) {
  try {
    const safeName = escapeHtml(candidate.name || 'Unknown');
    const safeSymbol = escapeHtml(candidate.symbol || 'UNKNOWN');
    const mint = candidate.mint;
    const totalTxs = Math.max(1, candidate.buysH1 + candidate.sellsH1);
    const buyRatioPct = (candidate.buysH1 / totalTxs) * 100;
    const kolDisplay = early.kolHits.length > 0 ? early.kolHits.join(', ') : 'None';

    const message = [
      `🏆 <b>ALPHA SCORE: ${alphaScore}/100</b>`,
      `🚀 <b>${safeName} ($${safeSymbol})</b>`,
      `💎 <b>MC:</b> <code>${formatUsd(candidate.marketCapUsd)}</code> | ⏱ <b>Age:</b> <code>${candidate.ageMinutes.toFixed(1)}m</code> | 🛡 <b>LP:</b> <code>${formatUsd(candidate.liquidityUsd)} ${escapeHtml(security.lpStatusLabel)}</code>`,
      ``,
      `📊 <b>1h Trading Stats:</b>`,
      `• <b>Vol:</b> <code>${formatUsd(candidate.volumeH1)}</code>`,
      `• <b>Buys/Sells:</b> <code>${candidate.buysH1}/${candidate.sellsH1}</code> (<code>${buyRatioPct.toFixed(0)}% Buys</code>)`,
      ``,
      `👨‍💻 <b>Dev:</b> <code>${escapeHtml(dev.devStatus)}</code> | <b>History:</b> <code>${escapeHtml(dev.historyLabel)}</code>`,
      ``,
      `🔎 <b>Holder & Early Wallet Analysis:</b>`,
      `• <b>Top 10:</b> <code>${holders.top10Pct.toFixed(1)}%</code> | <b>Top 1 Whale:</b> <code>${holders.top1Pct.toFixed(2)}%</code>`,
      `• <b>Snipers:</b> <code>${early.snipersCount}</code> | <b>Bundles:</b> <code>${early.bundledWalletsCount}</code> | <b>Insiders:</b> <code>${early.insidersCount}</code> | <b>KOLs:</b> <code>${escapeHtml(kolDisplay)}</code>`,
      `• <b>Early Buyers:</b> <code>${early.holdCount} Hold | ${early.soldPartCount} Sold Part | ${early.soldCount} Sold</code>`,
      ``,
      `📋 <b>CA:</b> <code>${mint}</code>`,
      ``,
      `🔗 <a href="https://pump.fun/coin/${mint}">Pump.fun</a> • ` +
        `<a href="https://photon-sol.tinyastro.io/en/lp/${mint}">Photon</a> • ` +
        `<a href="https://neo.bullx.io/terminal?chainId=1399811149&address=${mint}">BullX</a> • ` +
        `<a href="https://gmgn.ai/sol/token/${mint}">GMGN</a>`,
    ].join('\n');

    const url = `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`;
    const response = await axios.post(
      url,
      {
        chat_id: TELEGRAM_CHAT_ID,
        text: message,
        parse_mode: 'HTML',
        disable_web_page_preview: true,
      },
      { timeout: 8000 }
    );

    const messageId = response?.data?.result?.message_id || null;
    console.log(
      `✅ GOLDEN ALPHA ALERT SENT: $${candidate.symbol} (${mint}) | Score: ${alphaScore}/100 | MC: ${formatUsd(candidate.marketCapUsd)} [msg_id: ${messageId}]`
    );
    return messageId;
  } catch (err) {
    console.error(
      '❌ Failed to send Telegram message:',
      err.response?.data?.description || err.message
    );
    return null;
  }
}

async function sendMultiplierReply(mint, tracker, multiplier, currentMC) {
  try {
    const elapsed = formatElapsedTime(tracker.alertTime);
    const safeSymbol = escapeHtml(tracker.symbol || 'UNKNOWN');
    const text = `$${safeSymbol} ${multiplier.toFixed(1)}x 💹 ${formatMultiplierMc(tracker.initialMC)} ↗️ ${formatMultiplierMc(currentMC)} in ${elapsed}`;

    const url = `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`;
    await axios.post(
      url,
      {
        chat_id: TELEGRAM_CHAT_ID,
        text,
        parse_mode: 'HTML',
        reply_to_message_id: tracker.messageId,
        allow_sending_without_reply: true,
        disable_web_page_preview: true,
      },
      { timeout: 8000 }
    );

    console.log(`🚀 Multiplier alert sent: $${tracker.symbol} ${multiplier.toFixed(1)}x (${mint})`);
    return true;
  } catch (err) {
    console.error(
      `❌ Failed to send multiplier reply for $${tracker.symbol} (${mint}):`,
      err.response?.data?.description || err.message
    );
    return false;
  }
}

async function checkAllMultipliers() {
  // Never contact DexScreener when there are no tracked tokens
  if (trackedTokens.size === 0 || isCheckingMultipliers) return;
  isCheckingMultipliers = true;

  try {
    const now = Date.now();
    const activeMints = [];

    for (const [mint, tracker] of trackedTokens.entries()) {
      if (now - tracker.alertTime >= MULTIPLIER_TRACK_DURATION_MS) {
        trackedTokens.delete(mint);
        console.log(`⏹️ Multiplier tracking ended (3h limit) for $${tracker.symbol} (${mint})`);
      } else {
        activeMints.push(mint);
      }
    }

    if (trackedTokens.size === 0 || activeMints.length === 0) return;

    const pairsMap = await fetchDexScreenerPairsBatch(activeMints);
    if (pairsMap.size === 0) return;

    for (const mint of activeMints) {
      const tracker = trackedTokens.get(mint);
      if (!tracker || tracker.initialMC <= 0) continue;

      const pairInfo = pairsMap.get(mint);
      if (!pairInfo) continue;

      let currentMC = pairInfo.marketCapUsd;
      if (currentMC <= 0 && pairInfo.priceUsd > 0 && tracker.initialPriceUsd > 0) {
        currentMC = tracker.initialMC * (pairInfo.priceUsd / tracker.initialPriceUsd);
      }
      if (currentMC <= 0) continue;

      let targetLevel = null;
      for (const level of MULTIPLIER_LEVELS) {
        if (level > tracker.lastMultiplier && currentMC >= tracker.initialMC * level) {
          targetLevel = level;
        }
      }

      if (targetLevel !== null) {
        const sent = await sendMultiplierReply(mint, tracker, targetLevel, currentMC);
        if (sent) {
          tracker.lastMultiplier = targetLevel;
        }
        await sleep(300);
      }
    }
  } catch (err) {
    console.error('⚠️ Error in checkAllMultipliers:', err.message);
  } finally {
    isCheckingMultipliers = false;
  }
}

// ==========================================
// 9. Golden Filter Discovery & Deep Analysis Loop (Every 90s)
// ==========================================
async function scanGoldenCandidates() {
  if (isSleeping || isScanningDexScreener) return;
  isScanningDexScreener = true;

  try {
    const pairsMap = await discoverAndBatchSolanaPairs();
    if (pairsMap.size === 0) return;

    const now = Date.now();
    const gate1Passed = [];

    for (const pair of pairsMap.values()) {
      if (alertedTokens.has(pair.mint)) continue;

      const rejectedAt = rejectedTokensCache.get(pair.mint);
      if (rejectedAt && now - rejectedAt < REJECT_COOLDOWN_MS) continue;

      if (!pair.pairCreatedAt || pair.marketCapUsd <= 0) continue;

      const ageMinutes = (now - pair.pairCreatedAt) / 60000;
      if (ageMinutes < GATE1_MIN_AGE_MINUTES || ageMinutes > GATE1_MAX_AGE_MINUTES) continue;

      if (pair.buysH1 < GATE1_MIN_H1_BUYS) continue;
      if (pair.buysH1 <= pair.sellsH1) continue;
      if (pair.volumeH1 <= GATE1_MIN_H1_VOLUME_USD) continue;

      const isOnPumpFun = pair.dexId === 'pumpfun' || pair.dexId === 'pump.fun';
      const minLiq = isOnPumpFun ? GATE1_MIN_PUMPFUN_LIQ_USD : GATE1_MIN_LIQUIDITY_USD;
      if (pair.liquidityUsd < minLiq) continue;

      gate1Passed.push({
        ...pair,
        ageMinutes,
      });
    }

    if (gate1Passed.length === 0) {
      console.log(`🔎 Scanned ${pairsMap.size} Solana pairs (boosted + organic): 0 passed Golden Filter (14-28m).`);
      return;
    }

    gate1Passed.sort((a, b) => b.volumeH1 - a.volumeH1);
    console.log(
      `🎯 Gate 1 Passed (${gate1Passed.length} tokens in 14-28m Golden Window). Running Gate 2 Deep Analysis...`
    );

    for (const candidate of gate1Passed) {
      if (isSleeping) break;

      // 1. RugCheck + Mint/Freeze Authority + LP Lock check
      const security = await analyzeRugCheckAndAuthorities(candidate);
      if (!security.passed) {
        console.log(`🚫 Gate 2 Security rejected $${candidate.symbol} (${candidate.mint}): ${security.reason}`);
        rejectedTokensCache.set(candidate.mint, Date.now());
        continue;
      }

      // 2. Top 10 (<= 27%) & Top 1 Whale (<= 5%) check
      const holders = await analyzeTopHolders(candidate);
      if (!holders.passed) {
        console.log(`🚫 Gate 2 Holders rejected $${candidate.symbol} (${candidate.mint}): ${holders.reason}`);
        rejectedTokensCache.set(candidate.mint, Date.now());
        continue;
      }

      // 3. Earliest token context (Dev + first 15 buys)
      const earliestCtx = await fetchEarliestTokenContext(candidate.mint, security.creatorFromRugCheck);
      if (isSleeping) break;

      // 4. Dev holding (<= 5%) & history check
      const dev = await analyzeDevWallet(candidate.mint, earliestCtx.dev, holders.totalSupply);
      if (!dev.passed) {
        console.log(`🚫 Gate 2 Dev rejected $${candidate.symbol} (${candidate.mint}): ${dev.reason}`);
        rejectedTokensCache.set(candidate.mint, Date.now());
        continue;
      }

      // 5. First 15 buys: Snipers, Bundles, Insiders & Early Buyers Hold/Sold
      const early = await analyzeFirst15Buys(
        candidate.mint,
        earliestCtx.dev,
        earliestCtx.launchTimeMs,
        earliestCtx.earliestBuySigs,
        dev.fundedWallets
      );
      if (isSleeping) break;

      // Auto-reject if all early buyers sold OR Snipers + Bundles > 6
      if (early.holdCount === 0) {
        console.log(
          `🚫 Auto-rejected $${candidate.symbol} (${candidate.mint}): All early buyers sold (Early Buyers Hold === 0)`
        );
        rejectedTokensCache.set(candidate.mint, Date.now());
        continue;
      }

      if (early.snipersCount + early.bundledWalletsCount > MAX_SNIPERS_PLUS_BUNDLES) {
        console.log(
          `🚫 Auto-rejected $${candidate.symbol} (${candidate.mint}): Snipers + Bundles = ${early.snipersCount + early.bundledWalletsCount} (> ${MAX_SNIPERS_PLUS_BUNDLES})`
        );
        rejectedTokensCache.set(candidate.mint, Date.now());
        continue;
      }

      // 6. Calculate Alpha Score (0 - 100)
      const alphaScore = calculateAlphaScore({ candidate, holders, dev, early });
      console.log(
        `📊 Alpha Score for $${candidate.symbol} (${candidate.mint}): ${alphaScore}/100 (Buys: ${candidate.buysH1}, Liq: ${formatUsd(candidate.liquidityUsd)}, Hold: ${early.holdCount}, Snipers: ${early.snipersCount}, Bundles: ${early.bundledWalletsCount})`
      );

      if (alphaScore < MIN_ALPHA_SCORE) {
        console.log(`⏭️ Skipped $${candidate.symbol} (${candidate.mint}): Score ${alphaScore} < ${MIN_ALPHA_SCORE}`);
        rejectedTokensCache.set(candidate.mint, Date.now());
        continue;
      }

      // 7. Send Alert & Activate 10-Minute Cooldown
      const messageId = await sendTelegramAlphaAlert({
        candidate,
        alphaScore,
        security,
        holders,
        dev,
        early,
      });

      if (messageId) {
        alertedTokens.add(candidate.mint);

        if (candidate.marketCapUsd > 0) {
          trackedTokens.set(candidate.mint, {
            messageId,
            symbol: candidate.symbol || 'UNKNOWN',
            initialMC: candidate.marketCapUsd,
            initialPriceUsd: candidate.priceUsd,
            alertTime: Date.now(),
            lastMultiplier: 1,
          });
        }

        activateCooldown();
        break;
      }
    }
  } catch (err) {
    console.error('⚠️ Error in scanGoldenCandidates:', err.message);
  } finally {
    isScanningDexScreener = false;
  }
}

function startSchedulers() {
  setTimeout(() => {
    scanGoldenCandidates();
  }, 2000);

  // Run Golden Filter scan every 90 seconds
  setInterval(() => {
    scanGoldenCandidates();
  }, DISCOVERY_INTERVAL_MS);

  // Stagger Multiplier Tracker by 45s and run every 90 seconds
  setTimeout(() => {
    checkAllMultipliers();
    setInterval(() => {
      checkAllMultipliers();
    }, MULTIPLIER_CHECK_INTERVAL_MS);
  }, 45 * 1000);

  console.log('⏱️ Schedulers started: Solana Alpha Scanner (90s) & Multiplier Tracker (90s, staggered by 45s)');
}

// ==========================================
// 10. Memory Cleanup (Every 10 Minutes)
// ==========================================
function startMemoryCleanup() {
  setInterval(() => {
    try {
      const now = Date.now();
      let clearedRejects = 0;

      for (const [mint, rejectedAt] of rejectedTokensCache.entries()) {
        if (now - rejectedAt > REJECT_COOLDOWN_MS) {
          rejectedTokensCache.delete(mint);
          clearedRejects++;
        }
      }

      const statusLabel = isSleeping
        ? `Cooldown (${getSleepRemainingMinutes()}m left)`
        : 'Scanning Active';

      console.log(
        `🧹 Memory cleanup [${statusLabel}]: Cleared ${clearedRejects} rejected cache | Multipliers: ${trackedTokens.size} | RPC Queue: ${rpcQueue.length} | Alerts Sent: ${alertedTokens.size}`
      );
    } catch (err) {
      console.error('⚠️ Error in memory cleanup:', err.message);
    }
  }, CLEANUP_INTERVAL_MS);
}

// ==========================================
// 11. Process Protection & Keep-Alive HTTP Server (Render)
// ==========================================
process.on('uncaughtException', (err) => {
  console.error('🛡️ Uncaught Exception caught:', err.message);
});

process.on('unhandledRejection', (reason) => {
  console.error('🛡️ Unhandled Rejection caught:', reason);
});

try {
  const server = http.createServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(
      JSON.stringify({
        status: 'ok',
        scanner: 'Solana Smart Alpha Scanner (Boosted + Organic | 14m-28m | Top10 <=27% | Dev <=5%)',
        pollingIntervalSeconds: DISCOVERY_INTERVAL_MS / 1000,
        isSleeping,
        cooldownRemainingMinutes: getSleepRemainingMinutes(),
        trackedMultipliers: trackedTokens.size,
        rpcQueueLength: rpcQueue.length,
        alertedCount: alertedTokens.size,
        uptimeSeconds: Math.floor(process.uptime()),
      })
    );
  });

  server.listen(PORT, () => {
    console.log(`🌐 Keep-alive HTTP server listening on port ${PORT}`);
  });
} catch (err) {
  console.error('⚠️ Unable to start HTTP server:', err.message);
}

// ==========================================
// 12. Start Bot
// ==========================================
function startBot() {
  try {
    console.log('🚀 Starting Solana Smart Alpha Scanner (90s polling | Boosted+Organic | Top10 <=27% | Dev <=5% | Score >=75 | 10m sleep)...');
    startMemoryCleanup();
    startSchedulers();
  } catch (err) {
    console.error('❌ Startup error:', err.message);
  }
}

startBot();
