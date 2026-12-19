require('dotenv').config();
const WebSocket = require('ws');
const axios = require('axios');
const http = require('http');

// ==========================================
// 1. Configuration & Constants
// ==========================================
const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const TELEGRAM_CHAT_ID = process.env.TELEGRAM_CHAT_ID;
const SOLANA_RPC_URL = process.env.SOLANA_RPC_URL;
const SOLANA_WSS_URL = process.env.SOLANA_WSS_URL;

if (!TELEGRAM_BOT_TOKEN || !TELEGRAM_CHAT_ID || !SOLANA_RPC_URL || !SOLANA_WSS_URL) {
  console.error(
    '❌ Error: Missing required environment variables: TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, SOLANA_RPC_URL, SOLANA_WSS_URL'
  );
  process.exit(1);
}

const PORT = process.env.PORT || 10000;
const PUMP_WS_URL = 'wss://pumpportal.fun/api/data';

const SOL_MINT = 'So11111111111111111111111111111111111111112';
const JUPITER_PRICE_V2_BASE_URL = 'https://api.jup.ag/price/v2';
const JUPITER_PRICE_V3_BASE_URL = 'https://api.jup.ag/price/v3';
const DEXSCREENER_TOKENS_URL = 'https://api.dexscreener.com/latest/dex/tokens';
const RUGCHECK_BASE_URL = 'https://api.rugcheck.xyz/v1/tokens';

// Gate 1 & Scoring Thresholds
const GATE1_MAX_AGE_SECONDS = 60;                 // True token age <= 60s
const GATE1_SUB_TTL_SECONDS = 65;                 // Unsubscribe from Chainstack WSS after 65s
const GATE1_MIN_MC_USD = 60000;                   // MC > $60,000
const MAX_VALID_MC_USD = 10_000_000;              // Sanity cap: reject any MC > $10,000,000
const MIN_ALPHA_SCORE = 75;                       // Minimum Alpha Score to alert
const MIN_LP_LOCKED_PCT = 90;                     // Minimum LP lock/burn for migrated pools
const POST_ALERT_COOLDOWN_MS = 10 * 60 * 1000;    // 10-minute cooldown after sending alert

// Pump.fun Tokenomics & Curve Constants
const PUMP_TOTAL_SUPPLY = 1_000_000_000;          // 1B tokens
const PUMP_TOKEN_DECIMALS = 6;                    // 1,000,000 raw units per token
const PUMP_INITIAL_VIRTUAL_SOL = 30;
const PUMP_GRADUATION_SOL_RAISED = 85;

// Chainstack RPC Rate Limiter (Max 5 RPS)
const RPC_MAX_RPS = 5;
const RPC_MIN_INTERVAL_MS = 210;

// Multiplier Tracker Settings (Free Jupiter API)
const MULTIPLIER_LEVELS = [1.5, 2, 3, 5, 8, 10, 15, 20, 50];
const MULTIPLIER_CHECK_INTERVAL_MS = 30 * 1000;
const MULTIPLIER_TRACK_DURATION_MS = 3 * 60 * 60 * 1000; // 3 hours
const JUPITER_BATCH_SIZE = 50;

// Memory & Reconnect Settings
const RECONNECT_DELAY_MS = 5000;
const WINDOW_PRUNE_INTERVAL_MS = 10 * 1000;       // Prune > 65s subscriptions every 10s
const CLEANUP_INTERVAL_MS = 10 * 60 * 1000;       // Full memory cleanup every 10m
const MAX_TOKEN_RETENTION_MS = 60 * 60 * 1000;
const MAX_CHAINSTACK_SUBS = 150;

// Known KOL Wallets (Updatable list)
const KNOWN_KOLS = new Map([
  ['suqh5sHtr8HyJ7q8scBimULPkPpA557prMG47xCHQfK', 'Cupsey'],
  ['DNfuF1L62WWyW3pNakVkyGGFzVVhj4Yr52jSmdTyeBHm', 'Gake'],
  ['CyaE1VxvBrahnPWkqm5VsdCvyS2QmNht2UFrKJHga54o', 'Cented'],
  ['4Be9CvxqHW6BYiRAxW9Q3xu1ycTMWaL5z8NX4HR3ha7t', 'Mitch'],
  ['3h65MmPZksoKKySyEjn86n2k5k36hU7p4u7X67rQ38yN', 'Ansem'],
  ['AVAZvHLR2PcWpDf8BXY4rVxNHYRBytycHkcB5z5QNXYm', 'Frank'],
]);

// Solana Program IDs & Event Discriminators
const PUMP_PROGRAM_ID = '6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P';
const PUMPSWAP_PROGRAM_ID = 'pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA';
const RAYDIUM_V4_PROGRAM_ID = '675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8';
const RAYDIUM_CPMM_PROGRAM_ID = 'CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C';

const ANCHOR_CPI_EVENT_DISC = Buffer.from('e445a52e51cb9a1d', 'hex');
const PUMP_TRADE_EVENT_DISC = Buffer.from('bddb7fd34ee661ee', 'hex');
const PUMPSWAP_BUY_EVENT_DISC = Buffer.from([103, 244, 82, 31, 44, 245, 119, 119]);
const PUMPSWAP_SELL_EVENT_DISC = Buffer.from([62, 47, 55, 10, 165, 3, 220, 42]);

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

// In-Memory State
const tokens = new Map();
const alertedTokens = new Set();
const analyzedTokens = new Set();               // Prevent re-analyzing failed tokens
const trackedTokens = new Map();                // Multiplier tracker (runs even during cooldown)

let isSleeping = false;
let sleepUntil = 0;
let sleepTimer = null;

let isRunningDeepAnalysis = false;
let isCheckingMultipliers = false;

// Chainstack RPC Queue State
const rpcQueue = [];
let isProcessingRpcQueue = false;
let lastRpcDispatchAt = 0;
let rpcRateLimitCooldownUntil = 0;
const recentRpcTimestamps = [];

// Chainstack WebSocket Subscription State
let rpcReqId = 1;
const pendingSubRequests = new Map();
const subIdToMint = new Map();
const mintToSubId = new Map();

// WebSocket Instances
let pumpWs = null;
let pumpReconnectTimer = null;
let pumpPingInterval = null;

let chainstackWs = null;
let chainstackReconnectTimer = null;
let chainstackPingInterval = null;

// SOL Price Cache
let cachedSolPrice = { price: 0, updatedAt: 0 };

// ==========================================
// 2. Helper Functions
// ==========================================
const BASE58_ALPHABET = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz';

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function getSleepRemainingMinutes() {
  if (!isSleeping || sleepUntil <= Date.now()) return 0;
  return Number(((sleepUntil - Date.now()) / 60000).toFixed(1));
}

function encodeBase58(buffer) {
  try {
    if (!buffer || buffer.length === 0) return '';
    let num = BigInt('0x' + Buffer.from(buffer).toString('hex'));
    let encoded = '';
    while (num > 0n) {
      const rem = Number(num % 58n);
      num = num / 58n;
      encoded = BASE58_ALPHABET[rem] + encoded;
    }
    for (let i = 0; i < buffer.length && buffer[i] === 0; i++) {
      encoded = '1' + encoded;
    }
    return encoded;
  } catch (err) {
    return '';
  }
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
    if (amount >= 1_000) return `$${(amount / 1_000).toFixed(2)}K`;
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

function isPlaceholderTokenName(name, symbol) {
  const n = String(name || '').trim().toLowerCase();
  const s = String(symbol || '').trim().toLowerCase();
  return (
    !n ||
    n === 'unknown' ||
    n === 'unknown token' ||
    n === 'migrated token' ||
    !s ||
    s === 'unknown' ||
    s === 'migrated'
  );
}

function sendPumpWsPayload(payload) {
  try {
    if (pumpWs && pumpWs.readyState === WebSocket.OPEN) {
      pumpWs.send(JSON.stringify(payload));
    }
  } catch (err) {
    console.error('⚠️ Error sending message to PumpPortal:', err.message);
  }
}

function sendChainstackWsPayload(payload) {
  try {
    if (chainstackWs && chainstackWs.readyState === WebSocket.OPEN) {
      chainstackWs.send(JSON.stringify(payload));
      return true;
    }
    return false;
  } catch (err) {
    console.error('⚠️ Error sending message to Chainstack WSS:', err.message);
    return false;
  }
}

// ==========================================
// 3. Chainstack WSS Subscription & Cooldown Control
// ==========================================
function subscribeMintOnChainstack(mint) {
  try {
    if (isSleeping || !mint || alertedTokens.has(mint) || analyzedTokens.has(mint)) return;
    if (mintToSubId.has(mint)) return;

    if (mintToSubId.size >= MAX_CHAINSTACK_SUBS) {
      const oldestMint = subIdToMint.values().next().value;
      if (oldestMint) unsubscribeMintOnChainstack(oldestMint);
    }

    const id = rpcReqId++;
    pendingSubRequests.set(id, mint);

    const sent = sendChainstackWsPayload({
      jsonrpc: '2.0',
      id,
      method: 'logsSubscribe',
      params: [
        { mentions: [mint] },
        { commitment: 'confirmed' },
      ],
    });

    if (!sent) {
      pendingSubRequests.delete(id);
    }
  } catch (err) {
    console.error(`⚠️ Error in subscribeMintOnChainstack (${mint}):`, err.message);
  }
}

function unsubscribeMintOnChainstack(mint) {
  try {
    const subId = mintToSubId.get(mint);
    if (subId === undefined) return;

    mintToSubId.delete(mint);
    subIdToMint.delete(subId);

    sendChainstackWsPayload({
      jsonrpc: '2.0',
      id: rpcReqId++,
      method: 'logsUnsubscribe',
      params: [subId],
    });
  } catch (err) {
    console.error(`⚠️ Error in unsubscribeMintOnChainstack (${mint}):`, err.message);
  }
}

function unsubscribeAllFromChainstack() {
  try {
    const activeMints = [...mintToSubId.keys()];
    for (const mint of activeMints) {
      unsubscribeMintOnChainstack(mint);
    }
    pendingSubRequests.clear();
    if (activeMints.length > 0) {
      console.log(`🧊 Unsubscribed ${activeMints.length} Chainstack WSS streams.`);
    }
  } catch (err) {
    console.error('⚠️ Error in unsubscribeAllFromChainstack:', err.message);
  }
}

function activateCooldown() {
  try {
    if (isSleeping) return;

    isSleeping = true;
    sleepUntil = Date.now() + POST_ALERT_COOLDOWN_MS;

    unsubscribeAllFromChainstack();

    while (rpcQueue.length > 0) {
      const item = rpcQueue.shift();
      if (item && typeof item.resolve === 'function') {
        item.resolve(null);
      }
    }

    tokens.clear();

    if (sleepTimer) {
      clearTimeout(sleepTimer);
    }

    console.log(
      `😴 10-minute cooldown activated. Chainstack RPC/WSS paused; multiplier tracker remains active.`
    );

    sleepTimer = setTimeout(() => {
      try {
        isSleeping = false;
        sleepUntil = 0;
        sleepTimer = null;
        console.log('🔥 Cooldown ended! Smart Alpha Scanner resumed.');
      } catch (err) {
        console.error('⚠️ Error waking up from cooldown:', err.message);
      }
    }, POST_ALERT_COOLDOWN_MS);
  } catch (err) {
    console.error('⚠️ Error in activateCooldown:', err.message);
  }
}

// ==========================================
// 4. Free Jupiter & DexScreener Price / Metadata APIs
// ==========================================
async function getSolPriceUsd() {
  try {
    const now = Date.now();
    if (cachedSolPrice.price > 0 && now - cachedSolPrice.updatedAt < 60 * 1000) {
      return cachedSolPrice.price;
    }

    try {
      const resV2 = await axios.get(`${JUPITER_PRICE_V2_BASE_URL}?ids=${SOL_MINT}`, { timeout: 5000 });
      const priceV2 = Number(resV2?.data?.data?.[SOL_MINT]?.price);
      if (priceV2 > 0) {
        cachedSolPrice = { price: priceV2, updatedAt: now };
        return priceV2;
      }
    } catch (_) {}

    try {
      const resV3 = await axios.get(`${JUPITER_PRICE_V3_BASE_URL}?ids=${SOL_MINT}`, { timeout: 5000 });
      const priceV3 = Number(resV3?.data?.[SOL_MINT]?.usdPrice);
      if (priceV3 > 0) {
        cachedSolPrice = { price: priceV3, updatedAt: now };
        return priceV3;
      }
    } catch (_) {}

    try {
      const resCg = await axios.get(
        'https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd',
        { timeout: 5000 }
      );
      const priceCg = Number(resCg?.data?.solana?.usd);
      if (priceCg > 0) {
        cachedSolPrice = { price: priceCg, updatedAt: now };
        return priceCg;
      }
    } catch (_) {}

    return cachedSolPrice.price || 0;
  } catch (err) {
    console.error('⚠️ Unexpected error in getSolPriceUsd:', err.message);
    return cachedSolPrice.price || 0;
  }
}

async function fetchBatchTokenPricesUsd(mints) {
  const priceMap = new Map();
  try {
    if (!Array.isArray(mints) || mints.length === 0) return priceMap;

    for (let i = 0; i < mints.length; i += JUPITER_BATCH_SIZE) {
      const chunk = mints.slice(i, i + JUPITER_BATCH_SIZE);
      const idsParam = chunk.join(',');
      let fetchedFromV2 = false;

      try {
        const resV2 = await axios.get(`${JUPITER_PRICE_V2_BASE_URL}?ids=${idsParam}`, {
          timeout: 7000,
        });
        const dataObj = resV2?.data?.data;
        if (dataObj && typeof dataObj === 'object') {
          for (const mint of chunk) {
            const p = Number(dataObj[mint]?.price);
            if (Number.isFinite(p) && p > 0) {
              priceMap.set(mint, p);
              fetchedFromV2 = true;
            }
          }
        }
      } catch (_) {}

      if (!fetchedFromV2) {
        try {
          const resV3 = await axios.get(`${JUPITER_PRICE_V3_BASE_URL}?ids=${idsParam}`, {
            timeout: 7000,
          });
          const dataObj = resV3?.data;
          if (dataObj && typeof dataObj === 'object') {
            for (const mint of chunk) {
              const p = Number(dataObj[mint]?.usdPrice);
              if (Number.isFinite(p) && p > 0) {
                priceMap.set(mint, p);
              }
            }
          }
        } catch (v3Err) {
          console.error('⚠️ Failed to fetch batch token prices from Jupiter:', v3Err.message);
        }
      }
    }
  } catch (err) {
    console.error('⚠️ Error in fetchBatchTokenPricesUsd:', err.message);
  }
  return priceMap;
}

async function fetchDexScreenerTokenInfo(mint) {
  try {
    const res = await axios.get(`${DEXSCREENER_TOKENS_URL}/${mint}`, {
      headers: { Accept: 'application/json' },
      timeout: 6000,
    });

    const pairs = res?.data?.pairs;
    if (!Array.isArray(pairs) || pairs.length === 0) return null;

    const solPairs = pairs.filter((p) => String(p?.chainId || '').toLowerCase() === 'solana');
    if (solPairs.length === 0) return null;

    solPairs.sort((a, b) => (Number(b?.liquidity?.usd) || 0) - (Number(a?.liquidity?.usd) || 0));
    const best = solPairs[0];

    return {
      name: best?.baseToken?.name || null,
      symbol: best?.baseToken?.symbol || null,
      marketCapUsd: Number(best?.marketCap) || Number(best?.fdv) || 0,
      priceUsd: Number(best?.priceUsd) || 0,
    };
  } catch (err) {
    return null;
  }
}

// ==========================================
// 5. Chainstack HTTPS RPC Rate Limiter (Max 5 RPS)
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
      rpcRateLimitCooldownUntil = Date.now() + 2000;
      console.error(`⚠️ Chainstack RPC 429 on ${method}. Pausing queue for 2s...`);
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

// ==========================================
// 6. Zero-RPC Live Event Decoder & Normalized MC Math
// ==========================================
function matchEventDiscriminator(buf, targetDisc) {
  try {
    if (buf.length >= 8 && buf.subarray(0, 8).equals(targetDisc)) {
      return 8;
    }
    if (
      buf.length >= 16 &&
      buf.subarray(0, 8).equals(ANCHOR_CPI_EVENT_DISC) &&
      buf.subarray(8, 16).equals(targetDisc)
    ) {
      return 16;
    }
    return -1;
  } catch (err) {
    return -1;
  }
}

function normalizeSolAmount(rawSol) {
  const n = Number(rawSol) || 0;
  if (n <= 0) return 0;
  // Values > 1,000,000 are in lamports (1e9)
  return n > 1_000_000 ? n / 1e9 : n;
}

function normalizeTokenAmount(rawTokens, decimals = PUMP_TOKEN_DECIMALS) {
  const n = Number(rawTokens) || 0;
  if (n <= 0) return 0;
  const divisor = Math.pow(10, decimals);
  // Values > 1.5B are in raw base units and must be divided by 10^decimals (1,000,000 for Pump.fun)
  return n > 1_500_000_000 ? n / divisor : n;
}

function calculateMarketCapSol(token) {
  try {
    const supply = token.totalSupply > 0 ? token.totalSupply : PUMP_TOTAL_SUPPLY;
    const vSol = normalizeSolAmount(token.vSolInBondingCurve);
    const vTokens = normalizeTokenAmount(token.vTokensInBondingCurve, token.decimals || PUMP_TOKEN_DECIMALS);

    if (vSol > 0 && vTokens > 0) {
      const pricePerTokenSol = vSol / vTokens;
      return pricePerTokenSol * supply;
    }

    if (token.marketCapSol > 0 && token.marketCapSol < 100_000) {
      return token.marketCapSol;
    }

    return 0;
  } catch (err) {
    return 0;
  }
}

function decodeTradesFromLogs(logs, expectedMint, token) {
  const events = [];

  try {
    if (!Array.isArray(logs)) return events;

    let touchesRaydium = false;
    const tokenDivisor = Math.pow(10, token.decimals || PUMP_TOKEN_DECIMALS);

    for (const line of logs) {
      if (typeof line !== 'string') continue;

      if (
        line.includes(RAYDIUM_V4_PROGRAM_ID) ||
        line.includes(RAYDIUM_CPMM_PROGRAM_ID)
      ) {
        if (line.includes('Instruction: Swap') || line.includes('ray_log')) {
          touchesRaydium = true;
        }
      }

      if (!line.startsWith('Program data: ')) continue;

      const b64 = line.slice(14).trim();
      const buf = Buffer.from(b64, 'base64');

      // 1) Pump.fun TradeEvent
      const pumpOffset = matchEventDiscriminator(buf, PUMP_TRADE_EVENT_DISC);
      if (pumpOffset !== -1 && buf.length >= pumpOffset + 105) {
        const mint = encodeBase58(buf.subarray(pumpOffset, pumpOffset + 32));
        if (mint === expectedMint) {
          const solLamports = buf.readBigUInt64LE(pumpOffset + 32);
          const tokenRaw = buf.readBigUInt64LE(pumpOffset + 40);
          const isBuy = buf.readUInt8(pumpOffset + 48) !== 0;
          const user = encodeBase58(buf.subarray(pumpOffset + 49, pumpOffset + 81));
          const virtualSolReserves = buf.readBigUInt64LE(pumpOffset + 89);
          const virtualTokenReserves = buf.readBigUInt64LE(pumpOffset + 97);

          let marketCapSol = 0;
          if (virtualSolReserves > 0n && virtualTokenReserves > 0n) {
            const vSol = Number(virtualSolReserves) / 1e9;
            const vTokens = Number(virtualTokenReserves) / tokenDivisor;
            if (vTokens > 0) {
              token.vSolInBondingCurve = vSol;
              token.vTokensInBondingCurve = vTokens;
              marketCapSol = (vSol / vTokens) * PUMP_TOTAL_SUPPLY;
              token.marketCapSol = marketCapSol;
            }
          }

          events.push({
            txType: isBuy ? 'buy' : 'sell',
            solAmount: Number(solLamports) / 1e9,
            tokenAmount: Number(tokenRaw) / tokenDivisor,
            trader: user,
            marketCapSol,
          });
        }
        continue;
      }

      // 2) PumpSwap BuyEvent
      const psBuyOffset = matchEventDiscriminator(buf, PUMPSWAP_BUY_EVENT_DISC);
      if (psBuyOffset !== -1 && buf.length >= psBuyOffset + 176) {
        const baseAmountOut = buf.readBigUInt64LE(psBuyOffset + 8);
        const poolBaseReserves = buf.readBigUInt64LE(psBuyOffset + 40);
        const poolQuoteReserves = buf.readBigUInt64LE(psBuyOffset + 48);
        const userQuoteAmountIn = buf.readBigUInt64LE(psBuyOffset + 104);
        const user = encodeBase58(buf.subarray(psBuyOffset + 144, psBuyOffset + 176));

        // Guard against misordered quote/base reserves: quote WSOL on PumpSwap should be realistic (< 50,000 SOL)
        const qSol = Number(poolQuoteReserves) / 1e9;
        const bTokens = Number(poolBaseReserves) / tokenDivisor;
        let marketCapSol = 0;

        if (qSol > 0 && qSol < 50_000 && bTokens > 1000) {
          token.vSolInBondingCurve = qSol;
          token.vTokensInBondingCurve = bTokens;
          marketCapSol = (qSol / bTokens) * PUMP_TOTAL_SUPPLY;
          if (marketCapSol < 100_000) {
            token.marketCapSol = marketCapSol;
          }
        }

        events.push({
          txType: 'buy',
          solAmount: Number(userQuoteAmountIn) / 1e9,
          tokenAmount: Number(baseAmountOut) / tokenDivisor,
          trader: user,
          marketCapSol,
        });
        continue;
      }

      // 3) PumpSwap SellEvent
      const psSellOffset = matchEventDiscriminator(buf, PUMPSWAP_SELL_EVENT_DISC);
      if (psSellOffset !== -1 && buf.length >= psSellOffset + 176) {
        const baseAmountIn = buf.readBigUInt64LE(psSellOffset + 8);
        const poolBaseReserves = buf.readBigUInt64LE(psSellOffset + 40);
        const poolQuoteReserves = buf.readBigUInt64LE(psSellOffset + 48);
        const userQuoteAmountOut = buf.readBigUInt64LE(psSellOffset + 104);
        const user = encodeBase58(buf.subarray(psSellOffset + 144, psSellOffset + 176));

        const qSol = Number(poolQuoteReserves) / 1e9;
        const bTokens = Number(poolBaseReserves) / tokenDivisor;
        let marketCapSol = 0;

        if (qSol > 0 && qSol < 50_000 && bTokens > 1000) {
          token.vSolInBondingCurve = qSol;
          token.vTokensInBondingCurve = bTokens;
          marketCapSol = (qSol / bTokens) * PUMP_TOTAL_SUPPLY;
          if (marketCapSol < 100_000) {
            token.marketCapSol = marketCapSol;
          }
        }

        events.push({
          txType: 'sell',
          solAmount: Number(userQuoteAmountOut) / 1e9,
          tokenAmount: Number(baseAmountIn) / tokenDivisor,
          trader: user,
          marketCapSol,
        });
        continue;
      }
    }

    if (events.length === 0 && touchesRaydium) {
      events.push({
        txType: 'raydium_swap',
        solAmount: 0,
        tokenAmount: 0,
        trader: null,
        marketCapSol: 0,
      });
    }
  } catch (err) {
    console.error('⚠️ Error in decodeTradesFromLogs:', err.message);
  }

  return events;
}

// ==========================================
// 7. Deep On-Chain & Security Analysis Modules
// ==========================================
async function fetchTxV1(signature) {
  return chainstackRpcCall('getTransaction', [
    signature,
    { encoding: 'jsonParsed', maxSupportedTransactionVersion: 1, commitment: 'confirmed' },
  ]);
}

// Resolve true on-chain creation timestamp from oldest signature if discovered via migration
async function resolveTrueTokenAgeSeconds(token) {
  try {
    if (token.hasExactCreateTime) {
      return Math.max(0, (Date.now() - token.createdAt) / 1000);
    }

    const sigs = await chainstackRpcCall('getSignaturesForAddress', [
      token.mint,
      { limit: 1000 },
    ]);

    if (Array.isArray(sigs) && sigs.length > 0) {
      const oldestSig = sigs[sigs.length - 1];
      if (oldestSig?.blockTime) {
        token.createdAt = oldestSig.blockTime * 1000;
        token.hasExactCreateTime = true;
        return Math.max(0, (Date.now() - token.createdAt) / 1000);
      }
    }

    return Math.max(0, (Date.now() - token.createdAt) / 1000);
  } catch (err) {
    return Math.max(0, (Date.now() - token.createdAt) / 1000);
  }
}

// A. RugCheck + On-Chain Mint/Freeze Authority + Metadata Enrichment
async function analyzeRugCheckAndAuthorities(token) {
  try {
    const mint = token.mint;
    const [summaryRes, mintAccountRes] = await Promise.all([
      axios
        .get(`${RUGCHECK_BASE_URL}/${mint}/report/summary`, {
          headers: { Accept: 'application/json' },
          timeout: 8000,
        })
        .catch(() => null),
      chainstackRpcCall('getAccountInfo', [mint, { encoding: 'jsonParsed' }]),
    ]);

    const mintParsed = mintAccountRes?.value?.data?.parsed?.info;
    if (mintParsed) {
      if (Number.isFinite(Number(mintParsed.decimals))) {
        token.decimals = Number(mintParsed.decimals);
      }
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

    let rugCheckTokenName = summary?.tokenMeta?.name || null;
    let rugCheckTokenSymbol = summary?.tokenMeta?.symbol || null;

    if (token.migrated || isPlaceholderTokenName(token.name, token.symbol)) {
      try {
        const fullRes = await axios.get(`${RUGCHECK_BASE_URL}/${mint}/report`, {
          headers: { Accept: 'application/json' },
          timeout: 8000,
        });
        const full = fullRes?.data || {};

        if (!rugCheckTokenName && full?.tokenMeta?.name) rugCheckTokenName = full.tokenMeta.name;
        if (!rugCheckTokenSymbol && full?.tokenMeta?.symbol) rugCheckTokenSymbol = full.tokenMeta.symbol;

        if (Array.isArray(full.risks)) {
          const fullDanger = full.risks.find((r) => String(r?.level || '').toLowerCase() === 'danger');
          if (fullDanger) {
            return {
              passed: false,
              reason: `RugCheck danger risk: ${fullDanger.name || 'Unknown'}`,
            };
          }
        }
        if (Array.isArray(full.markets) && (lpLockedPct === null || !Number.isFinite(lpLockedPct))) {
          const lockMarket = full.markets.find((m) => m?.lp && Number.isFinite(Number(m.lp.lpLockedPct)));
          if (lockMarket) lpLockedPct = Number(lockMarket.lp.lpLockedPct);
        }
      } catch (_) {}
    }

    if (isPlaceholderTokenName(token.name, token.symbol)) {
      if (rugCheckTokenName) token.name = rugCheckTokenName;
      if (rugCheckTokenSymbol) token.symbol = rugCheckTokenSymbol;
    }

    if (token.migrated && lpLockedPct !== null && Number.isFinite(lpLockedPct) && lpLockedPct < MIN_LP_LOCKED_PCT) {
      return {
        passed: false,
        reason: `LP not locked/burned (${lpLockedPct.toFixed(1)}% < ${MIN_LP_LOCKED_PCT}%)`,
      };
    }

    const lpStatusLabel = token.migrated
      ? lpLockedPct !== null && lpLockedPct >= MIN_LP_LOCKED_PCT
        ? `Locked 🔒 (${lpLockedPct.toFixed(0)}%)`
        : 'Migrated Pool ✅'
      : 'Pump.fun Curve 🔒';

    return {
      passed: true,
      lpLockedPct: lpLockedPct ?? 100,
      lpStatusLabel,
    };
  } catch (err) {
    return { passed: false, reason: `Security check error: ${err.message}` };
  }
}

// B. Whale Distribution (Top 10 & Top 20 Holders excluding LP/Bonding Curve)
async function analyzeTop10And20Holders(token) {
  try {
    const [largestResult, supplyResult] = await Promise.all([
      chainstackRpcCall('getTokenLargestAccounts', [token.mint]),
      chainstackRpcCall('getTokenSupply', [token.mint]),
    ]);

    const accounts = largestResult?.value;
    if (!Array.isArray(accounts) || accounts.length === 0) {
      return { top10Pct: 0, top20Pct: 0, totalSupply: PUMP_TOTAL_SUPPLY };
    }

    const totalSupply = Number(supplyResult?.value?.uiAmount) || PUMP_TOTAL_SUPPLY;
    token.totalSupply = totalSupply;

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

      const isBondingCurveOrLp =
        (token.bondingCurveKey &&
          (ataAddress === token.bondingCurveKey || walletOwner === token.bondingCurveKey)) ||
        (walletOwner && KNOWN_LP_AUTHORITIES.has(walletOwner)) ||
        (walletProgramOwner && KNOWN_DEX_PROGRAMS.has(walletProgramOwner));

      if (isBondingCurveOrLp) continue;

      realHolders.push({
        address: walletOwner || ataAddress,
        percent: (uiAmount / totalSupply) * 100,
      });
    }

    const top10Pct = realHolders.slice(0, 10).reduce((s, h) => s + h.percent, 0);
    const top20Pct = realHolders.slice(0, 20).reduce((s, h) => s + h.percent, 0);

    return {
      top10Pct,
      top20Pct,
      totalSupply,
    };
  } catch (err) {
    console.error(`⚠️ Error in analyzeTop10And20Holders (${token.mint}):`, err.message);
    return { top10Pct: 0, top20Pct: 0, totalSupply: PUMP_TOTAL_SUPPLY };
  }
}

// C. Dev Behavior & Recent History Analysis (<= 15 signatures)
async function analyzeDevBehaviorAndHistory(token, totalSupply) {
  const result = {
    devStatus: token.devSold ? 'Sold ✅' : 'Holding ⚠️',
    devHoldingPct: 0,
    recentLaunches: 0,
    fundedWallets: new Set(),
    historyLabel: 'Clean ✅',
    isSerialRugger: false,
  };

  try {
    if (!token.dev) return result;

    const [devAccountsRes, devSigsRes] = await Promise.all([
      chainstackRpcCall('getTokenAccountsByOwner', [
        token.dev,
        { mint: token.mint },
        { encoding: 'jsonParsed' },
      ]),
      chainstackRpcCall('getSignaturesForAddress', [token.dev, { limit: 15 }]),
    ]);

    let devTokensHeld = 0;
    const devTokenAccounts = devAccountsRes?.value || [];
    for (const acc of devTokenAccounts) {
      devTokensHeld += Number(acc?.account?.data?.parsed?.info?.tokenAmount?.uiAmount) || 0;
    }

    result.devHoldingPct = totalSupply > 0 ? (devTokensHeld / totalSupply) * 100 : 0;
    if (devTokensHeld <= 10 || token.devSold) {
      result.devStatus = result.devHoldingPct < 0.05 ? 'Sold ✅' : `Sold Part (${result.devHoldingPct.toFixed(1)}%)`;
    } else {
      result.devStatus = `Holding ${result.devHoldingPct.toFixed(1)}% ⚠️`;
    }

    const sigs = Array.isArray(devSigsRes) ? devSigsRes.slice(0, 6) : [];
    const txs = await Promise.all(
      sigs
        .filter((s) => s && !s.err && s.signature)
        .map((s) => fetchTxV1(s.signature))
    );

    const createdMints = new Set();
    for (const tx of txs) {
      if (!tx || tx.meta?.err) continue;

      const logLines = tx.meta?.logMessages || [];
      const isCreateTx = logLines.some(
        (l) => typeof l === 'string' && (l.includes('Instruction: Create') || l.includes('Instruction: InitializeMint'))
      );

      if (isCreateTx) {
        const postTokenBalances = tx.meta?.postTokenBalances || [];
        for (const b of postTokenBalances) {
          if (b.mint && b.mint !== token.mint && b.mint !== SOL_MINT) {
            createdMints.add(b.mint);
          }
        }
      }

      const accountKeys = (tx.transaction?.message?.accountKeys || []).map((k) =>
        typeof k === 'string' ? k : k.pubkey
      );
      const devIdx = accountKeys.indexOf(token.dev);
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
              result.fundedWallets.add(receiver);
            }
          }
        }
      }
    }

    result.recentLaunches = createdMints.size;
    if (result.recentLaunches >= 3) {
      result.historyLabel = `Serial Deployer (${result.recentLaunches} recent) ⚠️`;
      result.isSerialRugger = true;
    } else if (result.recentLaunches > 0) {
      result.historyLabel = `${result.recentLaunches} prior launch(es)`;
    } else {
      result.historyLabel = 'Clean ✅';
    }
  } catch (err) {
    console.error(`⚠️ Error in analyzeDevBehaviorAndHistory (${token.mint}):`, err.message);
  }

  return result;
}

// D. Early Buyers, Snipers, Bundles, Insiders, KOLs & Hold Status
async function analyzeEarlyBuyersAndWallets(token, devFundedWallets) {
  const summary = {
    snipersCount: 0,
    bundledWalletsCount: 0,
    insidersCount: 0,
    kolHits: [],
    holdCount: 0,
    soldPartCount: 0,
    soldCount: 0,
    earlyBuyerCount: 0,
  };

  try {
    const earlyBuyCandidates = token.trades
      .filter((t) => t.txType === 'buy' || t.txType === 'raydium_swap')
      .slice(0, 18);

    if (earlyBuyCandidates.length === 0) return summary;

    const txDetails = await Promise.all(
      earlyBuyCandidates.map(async (entry) => {
        const tx = await fetchTxV1(entry.signature);
        return { entry, tx };
      })
    );

    const slotMap = new Map();
    const earlyBuyerMap = new Map();
    const sniperWallets = new Set();
    const insiderWallets = new Set();
    const kolSet = new Set();

    const launchTimeMs = token.createdAt;

    for (const { entry, tx } of txDetails) {
      if (!tx || tx.meta?.err) continue;

      const slot = tx.slot || entry.slot || 0;
      const blockTimeMs = tx.blockTime ? tx.blockTime * 1000 : entry.timestamp;

      const accountKeys = tx.transaction?.message?.accountKeys || [];
      let signerIdx = accountKeys.findIndex((k) => typeof k === 'object' && k.signer);
      if (signerIdx === -1) signerIdx = 0;
      const signerEntry = accountKeys[signerIdx];
      const buyer = typeof signerEntry === 'string' ? signerEntry : signerEntry?.pubkey || entry.trader;

      if (!buyer) continue;

      let preAmt = 0;
      let postAmt = 0;
      for (const p of tx.meta?.preTokenBalances || []) {
        if (p.mint === token.mint && p.owner === buyer) {
          preAmt += Number(p?.uiTokenAmount?.uiAmount) || 0;
        }
      }
      for (const p of tx.meta?.postTokenBalances || []) {
        if (p.mint === token.mint && p.owner === buyer) {
          postAmt += Number(p?.uiTokenAmount?.uiAmount) || 0;
        }
      }
      const boughtTokens = Math.max(0, postAmt - preAmt) || entry.tokenAmount || 0;
      if (boughtTokens <= 0) continue;

      if (buyer !== token.dev) {
        if (slot > 0) {
          if (!slotMap.has(slot)) slotMap.set(slot, new Set());
          slotMap.get(slot).add(buyer);
        }

        if (blockTimeMs - launchTimeMs <= 2000) {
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

    for (const t of token.trades) {
      if (t.trader && KNOWN_KOLS.has(t.trader)) {
        kolSet.add(KNOWN_KOLS.get(t.trader));
      }
    }

    const bundledWallets = new Set();
    for (const walletsInSlot of slotMap.values()) {
      if (walletsInSlot.size >= 2) {
        for (const w of walletsInSlot) bundledWallets.add(w);
      }
    }

    const topEarlyBuyers = [...earlyBuyerMap.entries()]
      .sort((a, b) => b[1].boughtTokens - a[1].boughtTokens)
      .slice(0, 5);

    summary.earlyBuyerCount = topEarlyBuyers.length;

    if (token.dev && topEarlyBuyers.length > 0) {
      const top3 = topEarlyBuyers.slice(0, 3);
      await Promise.all(
        top3.map(async ([buyerWallet]) => {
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
          if (keys.includes(token.dev)) {
            insiderWallets.add(buyerWallet);
          }
        })
      );
    }

    await Promise.all(
      topEarlyBuyers.map(async ([buyerWallet, info]) => {
        const balRes = await chainstackRpcCall('getTokenAccountsByOwner', [
          buyerWallet,
          { mint: token.mint },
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
    console.error(`⚠️ Error in analyzeEarlyBuyersAndWallets (${token.mint}):`, err.message);
  }

  return summary;
}

// ==========================================
// 8. Strict Alpha Score Calculator (Base 50, -10 per Sniper/Bundle)
// ==========================================
function calculateAlphaScore(metrics) {
  let score = 50; // Base score = 50

  // 1. Positive Bonuses (Max +50)
  const { buyRatioPct, uniqueBuyersCount, buyersVelocityPerMin } = metrics.flow;
  if (buyRatioPct >= 75) score += 10;
  else if (buyRatioPct >= 70) score += 6;
  else if (buyRatioPct >= 65) score += 3;

  if (uniqueBuyersCount >= 25 || buyersVelocityPerMin >= 25) score += 8;
  else if (uniqueBuyersCount >= 15 || buyersVelocityPerMin >= 15) score += 5;
  else if (uniqueBuyersCount >= 10) score += 2;

  // Early buyers holding bonus (max +14)
  const { snipersCount, bundledWalletsCount, insidersCount, holdCount, soldCount, kolHits } = metrics.early;
  score += Math.min(12, holdCount * 3);
  if (holdCount >= 2 && soldCount === 0) score += 2;

  // Holder distribution bonus (max +10)
  const { top10Pct, top20Pct } = metrics.holders;
  if (top10Pct < 20) score += 5;
  else if (top10Pct < 25) score += 3;

  if (top20Pct < 32) score += 5;
  else if (top20Pct < 40) score += 3;

  // Dev cleanliness & Bonding Curve bonus (max +8)
  const { devHoldingPct, isSerialRugger } = metrics.dev;
  if (devHoldingPct < 2 && !isSerialRugger) score += 5;
  else if (devHoldingPct < 4 && !isSerialRugger) score += 2;

  const { bondingCurvePct, isMigrated } = metrics.liquidity;
  if (isMigrated || bondingCurvePct >= 85) score += 3;

  // KOL bonus
  if (kolHits.length > 0) score += 2;

  // 2. Heavy Penalties (-10 per Sniper, -10 per Bundle, plus Insiders & Serial Dev)
  score -= snipersCount * 10;
  score -= bundledWalletsCount * 10;
  score -= insidersCount * 8;
  if (isSerialRugger) score -= 15;
  if (top10Pct > 30) score -= 10;

  return Math.min(100, Math.max(0, Math.round(score)));
}

// ==========================================
// 9. Telegram Alert & Free 30s Multiplier Tracker
// ==========================================
async function sendTelegramAlphaAlert(payload) {
  try {
    const {
      token,
      alphaScore,
      marketCapUsd,
      ageSeconds,
      security,
      flow,
      holders,
      dev,
      early,
    } = payload;

    const safeName = escapeHtml(token.name || 'Unknown Token');
    const safeSymbol = escapeHtml(token.symbol || 'UNKNOWN');
    const mint = token.mint;
    const kolDisplay = early.kolHits.length > 0 ? early.kolHits.join(', ') : 'None';

    const message = [
      `🏆 <b>ALPHA SCORE: ${alphaScore}/100</b>`,
      `🚀 <b>${safeName} ($${safeSymbol})</b>`,
      `💎 <b>MC:</b> <code>${formatUsd(marketCapUsd)}</code> | ⏱ <b>Age:</b> <code>${Math.round(ageSeconds)}s</code> | 🛡 <b>LP:</b> <code>${escapeHtml(security.lpStatusLabel)}</code>`,
      ``,
      `📊 <b>Trading Flow:</b>`,
      `• <b>Vol:</b> <code>${formatUsd(flow.totalVolumeUsd)} (${flow.totalVolumeSol.toFixed(1)} SOL)</code>`,
      `• <b>Buys/Sells:</b> <code>${flow.buyCount}/${flow.sellCount}</code> | <b>Buy Ratio:</b> <code>${flow.buyRatioPct.toFixed(0)}%</code>`,
      `• <b>Unique Buyers:</b> <code>${flow.uniqueBuyersCount}</code> (<code>${flow.buyersVelocityPerMin.toFixed(0)}/min</code>) | <b>Curve:</b> <code>${flow.bondingCurvePct.toFixed(0)}%</code>`,
      ``,
      `👨‍💻 <b>Dev Analysis:</b> <code>${escapeHtml(dev.devStatus)}</code> | <b>History:</b> <code>${escapeHtml(dev.historyLabel)}</code>`,
      ``,
      `🔎 <b>Wallet Analysis:</b>`,
      `• <b>Top 10:</b> <code>${holders.top10Pct.toFixed(1)}%</code> | <b>Top 20:</b> <code>${holders.top20Pct.toFixed(1)}%</code>`,
      `• <b>Snipers:</b> <code>${early.snipersCount}</code> | <b>Bundles:</b> <code>${early.bundledWalletsCount}</code> | <b>Insiders:</b> <code>${early.insidersCount}</code>`,
      `• <b>KOLs:</b> <code>${escapeHtml(kolDisplay)}</code>`,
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
    console.log(`✅ ALPHA ALERT SENT: $${token.symbol} (${mint}) | Score: ${alphaScore}/100 [msg_id: ${messageId}]`);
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
  if (isCheckingMultipliers) return;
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

    if (activeMints.length === 0) return;

    const pricesMap = await fetchBatchTokenPricesUsd(activeMints);
    if (pricesMap.size === 0) return;

    for (const mint of activeMints) {
      const tracker = trackedTokens.get(mint);
      if (!tracker || tracker.initialMC <= 0) continue;

      const currentPrice = pricesMap.get(mint);
      if (!currentPrice || currentPrice <= 0) continue;

      const currentMC = currentPrice * (tracker.totalSupply || PUMP_TOTAL_SUPPLY);
      if (currentMC > MAX_VALID_MC_USD * 50) continue; // Ignore bogus extreme outlier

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

function startMultiplierTracker() {
  setInterval(() => {
    checkAllMultipliers();
  }, MULTIPLIER_CHECK_INTERVAL_MS);
  console.log('📈 Free Jupiter multiplier tracker started (30s interval, always active)');
}

// ==========================================
// 10. Gate 1 & Deep Alpha Analysis Pipeline
// ==========================================
async function resolveValidatedMarketCapUsd(token, solPriceUsd, dexInfo) {
  try {
    const supply = token.totalSupply > 0 ? token.totalSupply : PUMP_TOTAL_SUPPLY;

    // 1. Prefer DexScreener MC if available and valid
    if (dexInfo && dexInfo.marketCapUsd > 0 && dexInfo.marketCapUsd <= MAX_VALID_MC_USD) {
      return dexInfo.marketCapUsd;
    }

    // 2. Fallback to Jupiter USD price * supply
    const jupMap = await fetchBatchTokenPricesUsd([token.mint]);
    const jupPrice = jupMap.get(token.mint);
    if (jupPrice > 0) {
      const jupMc = jupPrice * supply;
      if (jupMc > 0 && jupMc <= MAX_VALID_MC_USD) {
        return jupMc;
      }
    }

    // 3. Fallback to normalized bonding curve reserves formula
    const mcSol = calculateMarketCapSol(token);
    if (mcSol > 0 && solPriceUsd > 0) {
      return mcSol * solPriceUsd;
    }

    return 0;
  } catch (err) {
    return 0;
  }
}

async function evaluateGate1AndRunDeepAnalysis(token) {
  const mint = token?.mint;
  if (!mint) return;

  if (
    isSleeping ||
    isRunningDeepAnalysis ||
    alertedTokens.has(mint) ||
    analyzedTokens.has(mint)
  ) {
    return;
  }

  const now = Date.now();
  const initialAgeSeconds = (now - token.createdAt) / 1000;

  // Quick check using local createdAt when exact creation time is known
  if (token.hasExactCreateTime && initialAgeSeconds > GATE1_MAX_AGE_SECONDS) {
    unsubscribeMintOnChainstack(mint);
    return;
  }

  const solPriceUsd = cachedSolPrice.price || (await getSolPriceUsd());
  if (solPriceUsd <= 0) return;

  const mcSol = calculateMarketCapSol(token);
  const preliminaryMcUsd = mcSol * solPriceUsd;

  // Gate 1: MC must be > $60,000 and <= $10,000,000 (reject obvious 1000x anomalies)
  if (preliminaryMcUsd <= GATE1_MIN_MC_USD || preliminaryMcUsd > MAX_VALID_MC_USD) {
    if (preliminaryMcUsd > MAX_VALID_MC_USD) {
      analyzedTokens.add(mint);
      unsubscribeMintOnChainstack(mint);
    }
    return;
  }

  isRunningDeepAnalysis = true;
  analyzedTokens.add(mint);
  unsubscribeMintOnChainstack(mint);

  try {
    // Verify true on-chain age (never trust migration time!)
    const trueAgeSeconds = await resolveTrueTokenAgeSeconds(token);
    if (trueAgeSeconds > GATE1_MAX_AGE_SECONDS) {
      console.log(
        `⏳ Rejected $${token.symbol} (${mint}): True on-chain age is ${Math.round(trueAgeSeconds)}s (> ${GATE1_MAX_AGE_SECONDS}s)`
      );
      return;
    }

    // Fetch DexScreener info for real name/symbol & cross-checked MC
    const dexInfo = await fetchDexScreenerTokenInfo(mint);
    if (dexInfo) {
      if (isPlaceholderTokenName(token.name, token.symbol)) {
        if (dexInfo.name) token.name = dexInfo.name;
        if (dexInfo.symbol) token.symbol = dexInfo.symbol;
      }
    }

    // 1. Security & RugCheck Authorities (also enriches missing name/symbol from RugCheck)
    const security = await analyzeRugCheckAndAuthorities(token);
    if (!security.passed) {
      console.log(`🚫 Security rejected $${token.symbol} (${mint}): ${security.reason}`);
      return;
    }

    if (isSleeping) return;

    // 2. Top 10 & Top 20 Holders + Validated MC check (< $10M)
    const holders = await analyzeTop10And20Holders(token);
    if (isSleeping) return;

    const validatedMcUsd = await resolveValidatedMarketCapUsd(token, solPriceUsd, dexInfo);
    if (validatedMcUsd <= GATE1_MIN_MC_USD || validatedMcUsd > MAX_VALID_MC_USD) {
      console.log(
        `🚫 Rejected $${token.symbol} (${mint}): Invalid/Out-of-range MC (${formatUsd(validatedMcUsd)})`
      );
      return;
    }

    console.log(
      `🎯 Gate 1 Verified: $${token.symbol} (${mint}) | MC: ${formatUsd(validatedMcUsd)} | True Age: ${Math.round(trueAgeSeconds)}s. Running deep analysis...`
    );

    // 3. Volume & Flow Metrics
    const buyTrades = token.trades.filter((t) => t.txType === 'buy');
    const sellTrades = token.trades.filter((t) => t.txType === 'sell');
    const buyCount = buyTrades.length;
    const sellCount = sellTrades.length;
    const totalVolumeSol = token.trades.reduce((s, t) => s + (t.solAmount || 0), 0);
    const totalVolumeUsd = totalVolumeSol * solPriceUsd;
    const uniqueBuyersSet = new Set(buyTrades.map((t) => t.trader).filter(Boolean));
    const buyRatioPct = (buyCount / Math.max(1, buyCount + sellCount)) * 100;
    const buyersVelocityPerMin = uniqueBuyersSet.size / Math.max(0.1, trueAgeSeconds / 60);

    const vSolNormalized = normalizeSolAmount(token.vSolInBondingCurve);
    const bondingCurvePct = token.migrated
      ? 100
      : vSolNormalized > PUMP_INITIAL_VIRTUAL_SOL
      ? Math.min(100, ((vSolNormalized - PUMP_INITIAL_VIRTUAL_SOL) / PUMP_GRADUATION_SOL_RAISED) * 100)
      : 85;

    const flow = {
      buyCount,
      sellCount,
      totalVolumeSol,
      totalVolumeUsd,
      uniqueBuyersCount: uniqueBuyersSet.size,
      buyRatioPct,
      buyersVelocityPerMin,
      bondingCurvePct,
    };

    // 4. Dev Behavior & Early Wallets Analysis
    const dev = await analyzeDevBehaviorAndHistory(token, holders.totalSupply);
    if (isSleeping) return;

    const early = await analyzeEarlyBuyersAndWallets(token, dev.fundedWallets);
    if (isSleeping) return;

    // 5. Auto-Reject Corrupt Tokens:
    // - All early buyers sold (holdCount === 0)
    // - Snipers + Bundles combined > 5
    if (early.holdCount === 0) {
      console.log(
        `🚫 Auto-rejected $${token.symbol} (${mint}): All early buyers sold (Early Buyers Hold === 0)`
      );
      return;
    }

    if (early.snipersCount + early.bundledWalletsCount > 5) {
      console.log(
        `🚫 Auto-rejected $${token.symbol} (${mint}): Excessive Snipers + Bundles (${early.snipersCount} + ${early.bundledWalletsCount} > 5)`
      );
      return;
    }

    // 6. Calculate Strict Alpha Score (Base 50, -10 per Sniper/Bundle)
    const alphaScore = calculateAlphaScore({
      flow,
      liquidity: { bondingCurvePct, isMigrated: token.migrated },
      holders,
      dev,
      early,
    });

    console.log(
      `📊 Deep Analysis Result for $${token.symbol} (${mint}): Alpha Score = ${alphaScore}/100 (Hold: ${early.holdCount}, Snipers: ${early.snipersCount}, Bundles: ${early.bundledWalletsCount}, Insiders: ${early.insidersCount})`
    );

    if (alphaScore < MIN_ALPHA_SCORE) {
      console.log(`⏭️ Skipped $${token.symbol} (${mint}): Alpha Score ${alphaScore} < ${MIN_ALPHA_SCORE}`);
      return;
    }

    const messageId = await sendTelegramAlphaAlert({
      token,
      alphaScore,
      marketCapUsd: validatedMcUsd,
      ageSeconds: trueAgeSeconds,
      security,
      flow,
      holders,
      dev,
      early,
    });

    if (messageId) {
      alertedTokens.add(mint);

      if (validatedMcUsd > 0) {
        trackedTokens.set(mint, {
          messageId,
          symbol: token.symbol || 'UNKNOWN',
          initialMC: validatedMcUsd,
          totalSupply: holders.totalSupply || PUMP_TOTAL_SUPPLY,
          alertTime: Date.now(),
          lastMultiplier: 1,
        });
      }

      activateCooldown();
    }
  } catch (err) {
    console.error(`⚠️ Error in deep analysis for ${mint}:`, err.message);
  } finally {
    isRunningDeepAnalysis = false;
  }
}

// ==========================================
// 11. PumpPortal Discovery & Chainstack WSS Handlers
// ==========================================
function handleTokenCreate(data) {
  try {
    if (isSleeping) return;

    const mint = data.mint;
    if (!mint || alertedTokens.has(mint) || analyzedTokens.has(mint)) return;

    const now = Date.now();
    if (!tokens.has(mint)) {
      const newToken = {
        mint,
        name: data.name || 'Unknown',
        symbol: data.symbol || 'UNKNOWN',
        dev: data.traderPublicKey || null,
        bondingCurveKey: data.bondingCurveKey || null,
        createdAt: now,
        hasExactCreateTime: true,
        decimals: PUMP_TOKEN_DECIMALS,
        totalSupply: PUMP_TOTAL_SUPPLY,
        marketCapSol: Number(data.marketCapSol) || 0,
        vSolInBondingCurve: normalizeSolAmount(data.vSolInBondingCurve),
        vTokensInBondingCurve: normalizeTokenAmount(data.vTokensInBondingCurve, PUMP_TOKEN_DECIMALS),
        migrated: false,
        pool: 'Pump.fun',
        devSold: false,
        trades: [],
        seenSignatures: new Set(),
      };

      const initialSol = normalizeSolAmount(data.solAmount);
      if (initialSol > 0 && data.signature) {
        newToken.seenSignatures.add(data.signature);
        newToken.trades.push({
          signature: data.signature,
          txType: 'buy',
          solAmount: initialSol,
          tokenAmount: normalizeTokenAmount(data.initialBuy, PUMP_TOKEN_DECIMALS),
          trader: data.traderPublicKey || null,
          timestamp: now,
          slot: 0,
        });
      }

      tokens.set(mint, newToken);
      subscribeMintOnChainstack(mint);
    }
  } catch (err) {
    console.error('⚠️ Error in handleTokenCreate:', err.message);
  }
}

function handleTokenMigration(data) {
  try {
    if (isSleeping) return;

    const mint = data.mint;
    if (!mint || alertedTokens.has(mint)) return;

    const now = Date.now();
    const poolName = data.pool || 'PumpSwap/Raydium';

    if (tokens.has(mint)) {
      const token = tokens.get(mint);
      token.migrated = true;
      token.pool = poolName;
      if (data.name && isPlaceholderTokenName(token.name, token.symbol)) token.name = data.name;
      if (data.symbol && isPlaceholderTokenName(token.name, token.symbol)) token.symbol = data.symbol;

      // Only re-analyze if true age from original creation is still <= 60s
      if ((now - token.createdAt) / 1000 <= GATE1_MAX_AGE_SECONDS) {
        analyzedTokens.delete(mint);
        subscribeMintOnChainstack(mint);
      }
    } else {
      // Unknown original creation time -> resolve true age via getSignaturesForAddress before alerting!
      tokens.set(mint, {
        mint,
        name: data.name || 'Migrated Token',
        symbol: data.symbol || 'MIGRATED',
        dev: data.traderPublicKey || data.creator || null,
        bondingCurveKey: data.bondingCurveKey || null,
        createdAt: now,
        hasExactCreateTime: false,
        decimals: PUMP_TOKEN_DECIMALS,
        totalSupply: PUMP_TOTAL_SUPPLY,
        marketCapSol: Number(data.marketCapSol) || 0,
        vSolInBondingCurve: 0,
        vTokensInBondingCurve: 0,
        migrated: true,
        pool: poolName,
        devSold: false,
        trades: [],
        seenSignatures: new Set(),
      });

      subscribeMintOnChainstack(mint);
    }
  } catch (err) {
    console.error('⚠️ Error in handleTokenMigration:', err.message);
  }
}

function handlePumpPortalMessage(rawMessage) {
  try {
    const data = JSON.parse(rawMessage.toString());

    if (data.message && !data.mint) {
      console.log('ℹ️ PumpPortal:', data.message);
      return;
    }
    if (data.errors) {
      console.warn('⚠️ PumpPortal warning:', JSON.stringify(data.errors));
      return;
    }

    if (isSleeping) return;

    if (data.txType === 'create') {
      handleTokenCreate(data);
    } else if (data.txType === 'migrate' || (data.mint && data.pool && !data.txType)) {
      handleTokenMigration(data);
    }
  } catch (err) {
    console.error('⚠️ Error parsing PumpPortal message:', err.message);
  }
}

function handleChainstackWssMessage(rawMessage) {
  try {
    const msg = JSON.parse(rawMessage.toString());

    if (msg.id && pendingSubRequests.has(msg.id)) {
      const mint = pendingSubRequests.get(msg.id);
      pendingSubRequests.delete(msg.id);

      if (typeof msg.result === 'number') {
        if (isSleeping) {
          sendChainstackWsPayload({
            jsonrpc: '2.0',
            id: rpcReqId++,
            method: 'logsUnsubscribe',
            params: [msg.result],
          });
          return;
        }
        subIdToMint.set(msg.result, mint);
        mintToSubId.set(mint, msg.result);
      } else if (msg.error) {
        console.warn(`⚠️ Chainstack WSS subscription failed for ${mint}:`, msg.error.message);
      }
      return;
    }

    if (msg.method === 'logsNotification' && msg.params?.result?.value) {
      const subId = msg.params.subscription;
      const mint = subIdToMint.get(subId);
      if (!mint) return;

      const token = tokens.get(mint);
      if (!token || isSleeping || alertedTokens.has(mint) || analyzedTokens.has(mint)) {
        unsubscribeMintOnChainstack(mint);
        return;
      }

      const slot = msg.params.result.context?.slot || 0;
      const { signature, err: txErr, logs } = msg.params.result.value;
      if (txErr || !signature) return;

      if (token.seenSignatures.has(signature)) return;
      token.seenSignatures.add(signature);

      const now = Date.now();
      const events = decodeTradesFromLogs(logs, mint, token);

      for (const ev of events) {
        if (ev.txType === 'sell' && token.dev && ev.trader === token.dev) {
          token.devSold = true;
        }
        token.trades.push({
          signature,
          txType: ev.txType,
          solAmount: ev.solAmount,
          tokenAmount: ev.tokenAmount,
          trader: ev.trader,
          timestamp: now,
          slot,
        });
      }

      if (events.length > 0) {
        evaluateGate1AndRunDeepAnalysis(token);
      }
    }
  } catch (err) {
    console.error('⚠️ Error in handleChainstackWssMessage:', err.message);
  }
}

// ==========================================
// 12. WebSocket Connections & Auto-Reconnect
// ==========================================
function schedulePumpReconnect() {
  try {
    if (pumpPingInterval) {
      clearInterval(pumpPingInterval);
      pumpPingInterval = null;
    }
    if (pumpReconnectTimer) return;

    console.log(`🔄 Reconnecting to PumpPortal in ${RECONNECT_DELAY_MS / 1000}s...`);
    pumpReconnectTimer = setTimeout(() => {
      pumpReconnectTimer = null;
      connectPumpPortalWs();
    }, RECONNECT_DELAY_MS);
  } catch (err) {
    console.error('⚠️ Error in schedulePumpReconnect:', err.message);
  }
}

function connectPumpPortalWs() {
  try {
    if (pumpWs) {
      try {
        pumpWs.removeAllListeners();
        pumpWs.terminate();
      } catch (_) {}
      pumpWs = null;
    }

    console.log('🔌 Connecting to PumpPortal WebSocket...');
    pumpWs = new WebSocket(PUMP_WS_URL);

    pumpWs.on('open', () => {
      try {
        console.log('🟢 Connected successfully to PumpPortal WebSocket');
        sendPumpWsPayload({ method: 'subscribeNewToken' });
        sendPumpWsPayload({ method: 'subscribeMigration' });

        if (pumpPingInterval) clearInterval(pumpPingInterval);
        pumpPingInterval = setInterval(() => {
          try {
            if (pumpWs && pumpWs.readyState === WebSocket.OPEN) {
              pumpWs.ping();
            }
          } catch (_) {}
        }, 45000);
      } catch (err) {
        console.error('⚠️ Error in PumpPortal open handler:', err.message);
      }
    });

    pumpWs.on('message', handlePumpPortalMessage);

    pumpWs.on('close', (code) => {
      console.warn(`🔴 PumpPortal WebSocket closed (Code: ${code})`);
      schedulePumpReconnect();
    });

    pumpWs.on('error', (err) => {
      console.error('❌ PumpPortal WebSocket error:', err.message);
      try {
        pumpWs.close();
      } catch (_) {
        schedulePumpReconnect();
      }
    });
  } catch (err) {
    console.error('❌ Failed to initialize PumpPortal WebSocket:', err.message);
    schedulePumpReconnect();
  }
}

function scheduleChainstackReconnect() {
  try {
    if (chainstackPingInterval) {
      clearInterval(chainstackPingInterval);
      chainstackPingInterval = null;
    }
    if (chainstackReconnectTimer) return;

    console.log(`🔄 Reconnecting to Chainstack WSS in ${RECONNECT_DELAY_MS / 1000}s...`);
    chainstackReconnectTimer = setTimeout(() => {
      chainstackReconnectTimer = null;
      connectChainstackWss();
    }, RECONNECT_DELAY_MS);
  } catch (err) {
    console.error('⚠️ Error in scheduleChainstackReconnect:', err.message);
  }
}

function connectChainstackWss() {
  try {
    if (chainstackWs) {
      try {
        chainstackWs.removeAllListeners();
        chainstackWs.terminate();
      } catch (_) {}
      chainstackWs = null;
    }

    pendingSubRequests.clear();
    subIdToMint.clear();
    mintToSubId.clear();

    console.log('🔌 Connecting to Chainstack Solana WebSocket...');
    chainstackWs = new WebSocket(SOLANA_WSS_URL);

    chainstackWs.on('open', () => {
      try {
        console.log('🟢 Connected successfully to Chainstack Solana WSS');

        if (!isSleeping) {
          const now = Date.now();
          for (const [mint, token] of tokens.entries()) {
            const ageSec = (now - token.createdAt) / 1000;
            if (!alertedTokens.has(mint) && !analyzedTokens.has(mint) && ageSec <= GATE1_SUB_TTL_SECONDS) {
              subscribeMintOnChainstack(mint);
            }
          }
        }

        if (chainstackPingInterval) clearInterval(chainstackPingInterval);
        chainstackPingInterval = setInterval(() => {
          try {
            if (chainstackWs && chainstackWs.readyState === WebSocket.OPEN) {
              chainstackWs.ping();
            }
          } catch (_) {}
        }, 30000);
      } catch (err) {
        console.error('⚠️ Error in Chainstack open handler:', err.message);
      }
    });

    chainstackWs.on('message', handleChainstackWssMessage);

    chainstackWs.on('close', (code) => {
      console.warn(`🔴 Chainstack WSS closed (Code: ${code})`);
      scheduleChainstackReconnect();
    });

    chainstackWs.on('error', (err) => {
      console.error('❌ Chainstack WSS error:', err.message);
      try {
        chainstackWs.close();
      } catch (_) {
        scheduleChainstackReconnect();
      }
    });
  } catch (err) {
    console.error('❌ Failed to initialize Chainstack WSS:', err.message);
    scheduleChainstackReconnect();
  }
}

// ==========================================
// 13. Fast Window Pruning (<= 65s) & 10-Min Memory Cleanup
// ==========================================
function startCleanupTasks() {
  setInterval(() => {
    try {
      if (isSleeping) {
        if (mintToSubId.size > 0) unsubscribeAllFromChainstack();
        return;
      }

      const now = Date.now();
      for (const mint of mintToSubId.keys()) {
        const token = tokens.get(mint);
        if (
          !token ||
          alertedTokens.has(mint) ||
          analyzedTokens.has(mint) ||
          (token.hasExactCreateTime && (now - token.createdAt) / 1000 > GATE1_SUB_TTL_SECONDS) ||
          (!token.hasExactCreateTime && (now - token.createdAt) / 1000 > GATE1_SUB_TTL_SECONDS)
        ) {
          unsubscribeMintOnChainstack(mint);
        }
      }
    } catch (err) {
      console.error('⚠️ Error pruning expired subscriptions:', err.message);
    }
  }, WINDOW_PRUNE_INTERVAL_MS);

  setInterval(() => {
    try {
      const now = Date.now();
      let deletedCount = 0;

      for (const [mint, token] of tokens.entries()) {
        if (now - token.createdAt > MAX_TOKEN_RETENTION_MS) {
          unsubscribeMintOnChainstack(mint);
          tokens.delete(mint);
          analyzedTokens.delete(mint);
          deletedCount++;
        }
      }

      const statusLabel = isSleeping
        ? `Cooldown (${getSleepRemainingMinutes()}m left)`
        : 'Scanning Active';

      console.log(
        `🧹 Memory cleanup [${statusLabel}]: Removed ${deletedCount} expired | Tracked: ${tokens.size} | Chainstack Subs: ${mintToSubId.size} | Multipliers: ${trackedTokens.size} | RPC Queue: ${rpcQueue.length} | Alerts Sent: ${alertedTokens.size}`
      );
    } catch (err) {
      console.error('⚠️ Error in memory cleanup:', err.message);
    }
  }, CLEANUP_INTERVAL_MS);
}

// ==========================================
// 14. Process Protection & Keep-Alive HTTP Server (Render)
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
        scanner: 'Solana Smart Alpha Scanner',
        gate1: `Age <= ${GATE1_MAX_AGE_SECONDS}s & $${GATE1_MIN_MC_USD} < MC <= $${MAX_VALID_MC_USD}`,
        minAlphaScore: MIN_ALPHA_SCORE,
        isSleeping,
        cooldownRemainingMinutes: getSleepRemainingMinutes(),
        activeChainstackSubs: mintToSubId.size,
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
// 15. Start Scanner
// ==========================================
async function startBot() {
  try {
    console.log('🚀 Starting Solana Smart Alpha Scanner (Fixed MC Math | Strict Alpha Score >= 75)...');
    await getSolPriceUsd();
    setInterval(() => {
      getSolPriceUsd();
    }, 60 * 1000);

    startCleanupTasks();
    startMultiplierTracker();
    connectChainstackWss();
    connectPumpPortalWs();
  } catch (err) {
    console.error('❌ Startup error:', err.message);
  }
}

startBot();
