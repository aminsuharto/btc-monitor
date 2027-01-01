/*
 * anomaly-worker.js
 * Web Worker untuk analisis anomali candlestick (Z-Score log-return & RVOL strictly prior)
 * Mendukung pembatalan/pengabaian pekerjaan lama berdasarkan requestId/pair/sessionId.
 */

const FIXED_TF_MS = {
  "1m": 60 * 1000,
  "3m": 3 * 60 * 1000,
  "5m": 5 * 60 * 1000,
  "15m": 15 * 60 * 1000,
  "30m": 30 * 60 * 1000,
  "1h": 60 * 60 * 1000,
  "2h": 2 * 60 * 60 * 1000,
  "4h": 4 * 60 * 60 * 1000,
  "6h": 6 * 60 * 60 * 1000,
  "8h": 8 * 60 * 60 * 1000,
  "12h": 12 * 60 * 60 * 1000,
  "1d": 24 * 60 * 60 * 1000,
  "3d": 3 * 24 * 60 * 60 * 1000,
  "1w": 7 * 24 * 60 * 60 * 1000
};

const DEFAULT_CONFIG = {
  windowN: 20,
  windowM: 20,
  zUp: 2.0,
  zDown: -2.0,
  rvolMin: 1.5
};

let latestRequestId = -Infinity;
let latestPair = null;
let latestSessionId = undefined;

function parseRequestId(requestId) {
  const num = Number(requestId);
  return Number.isFinite(num) ? num : null;
}

function isJobActive(requestId, pair, sessionId) {
  const rid = parseRequestId(requestId);
  if (rid !== null && rid !== latestRequestId) return false;
  if (pair !== latestPair) return false;
  if (latestSessionId !== undefined && sessionId !== latestSessionId) return false;
  return true;
}

function firstDefined() {
  for (let i = 0; i < arguments.length; i++) {
    if (arguments[i] !== undefined && arguments[i] !== null) return arguments[i];
  }
  return undefined;
}

function resolveConfig(rawConfig = {}) {
  const windowN = Math.max(
    2,
    Math.floor(Number(firstDefined(rawConfig.windowN, rawConfig.N, rawConfig.zWindow, DEFAULT_CONFIG.windowN)))
  );
  const windowM = Math.max(
    1,
    Math.floor(Number(firstDefined(rawConfig.windowM, rawConfig.M, rawConfig.rvolWindow, DEFAULT_CONFIG.windowM)))
  );
  const zThreshold = rawConfig.zThreshold !== undefined ? Math.abs(Number(rawConfig.zThreshold)) : null;
  const zUp = Number.isFinite(Number(rawConfig.zUp))
    ? Number(rawConfig.zUp)
    : zThreshold !== null && Number.isFinite(zThreshold)
      ? zThreshold
      : DEFAULT_CONFIG.zUp;
  const zDown = Number.isFinite(Number(rawConfig.zDown))
    ? Number(rawConfig.zDown)
    : zThreshold !== null && Number.isFinite(zThreshold)
      ? -zThreshold
      : DEFAULT_CONFIG.zDown;
  const rawRvolMin = firstDefined(rawConfig.rvolMin, rawConfig.rvol_min);
  const rvolMin = Number.isFinite(Number(rawRvolMin))
    ? Number(rawRvolMin)
    : DEFAULT_CONFIG.rvolMin;

  return {
    windowN: Number.isFinite(windowN) ? windowN : DEFAULT_CONFIG.windowN,
    windowM: Number.isFinite(windowM) ? windowM : DEFAULT_CONFIG.windowM,
    zUp,
    zDown,
    rvolMin
  };
}

function getNextMonthOpenUtcMs(openTimeMs) {
  const d = new Date(openTimeMs);
  return Date.UTC(
    d.getUTCFullYear(),
    d.getUTCMonth() + 1,
    d.getUTCDate(),
    d.getUTCHours(),
    d.getUTCMinutes(),
    d.getUTCSeconds(),
    d.getUTCMilliseconds()
  );
}

function parseDynamicTfMs(interval) {
  if (typeof interval !== "string" || !interval.trim()) return null;
  const trimmed = interval.trim();
  if (Object.prototype.hasOwnProperty.call(FIXED_TF_MS, trimmed)) {
    return FIXED_TF_MS[trimmed];
  }
  const match = trimmed.match(/^(\d+)([mhdw])$/);
  if (!match) return null;
  const amount = Number(match[1]);
  const unit = match[2];
  if (!Number.isFinite(amount) || amount <= 0) return null;
  if (unit === "m") return amount * 60 * 1000;
  if (unit === "h") return amount * 60 * 60 * 1000;
  if (unit === "d") return amount * 24 * 60 * 60 * 1000;
  if (unit === "w") return amount * 7 * 24 * 60 * 60 * 1000;
  return null;
}

function getExpectedTfMs(prevOpenTimeMs, interval) {
  if (interval === "1M") {
    return getNextMonthOpenUtcMs(prevOpenTimeMs) - prevOpenTimeMs;
  }
  const monthMatch = typeof interval === "string" ? interval.trim().match(/^(\d+)M$/) : null;
  if (monthMatch) {
    const months = Number(monthMatch[1]);
    if (Number.isFinite(months) && months > 0) {
      const d = new Date(prevOpenTimeMs);
      const nextMs = Date.UTC(
        d.getUTCFullYear(),
        d.getUTCMonth() + months,
        d.getUTCDate(),
        d.getUTCHours(),
        d.getUTCMinutes(),
        d.getUTCSeconds(),
        d.getUTCMilliseconds()
      );
      return nextMs - prevOpenTimeMs;
    }
  }
  return parseDynamicTfMs(interval);
}

function normalizeCandle(raw, inputIndex) {
  if (!raw || typeof raw !== "object") return null;

  if (Array.isArray(raw)) {
    const t = Number(raw[0]);
    if (!Number.isFinite(t)) return null;
    return {
      t,
      o: Number(raw[1]),
      h: Number(raw[2]),
      l: Number(raw[3]),
      c: Number(raw[4]),
      v: Number(raw[5]),
      closeTime: raw[6] !== undefined ? Number(raw[6]) : null,
      _inputIndex: inputIndex
    };
  }

  const t = Number(firstDefined(raw.t, raw.open_time, raw.openTime));
  if (!Number.isFinite(t)) return null;

  const rawCloseTime = firstDefined(raw.closeTime, raw.close_time);
  return {
    t,
    o: Number(firstDefined(raw.o, raw.open)),
    h: Number(firstDefined(raw.h, raw.high)),
    l: Number(firstDefined(raw.l, raw.low)),
    c: Number(firstDefined(raw.c, raw.close)),
    v: Number(firstDefined(raw.v, raw.volume)),
    closeTime: rawCloseTime !== undefined ? Number(rawCloseTime) : null,
    _inputIndex: inputIndex
  };
}

function prepareSeries(rawCandles, mode, cursor) {
  if (!Array.isArray(rawCandles) || rawCandles.length === 0) {
    return { series: [], appliedCursor: null };
  }

  const normalized = [];
  for (let i = 0; i < rawCandles.length; i++) {
    const item = normalizeCandle(rawCandles[i], i);
    if (item) normalized.push(item);
  }

  // Urutkan naik berdasar open_time, pertahankan urutan input untuk tie-break keep="last"
  normalized.sort((a, b) => (a.t - b.t) || (a._inputIndex - b._inputIndex));

  // Deduplikasi berdasarkan open_time dengan aturan keep="last"
  const byOpenTime = new Map();
  for (let i = 0; i < normalized.length; i++) {
    const item = normalized[i];
    byOpenTime.set(item.t, item);
  }

  let series = Array.from(byOpenTime.values()).map(({ _inputIndex, ...candle }) => candle);

  // Pada mode HISTORY, potong seluruh data setelah cursor (pertahankan indeks 0..cursor)
  let appliedCursor = null;
  const isHistory = String(mode || "").toUpperCase() === "HISTORY";
  if (isHistory && cursor !== null && cursor !== undefined && cursor !== "") {
    const cursorIdx = Math.floor(Number(cursor));
    if (Number.isFinite(cursorIdx)) {
      if (cursorIdx < 0) {
        series = [];
        appliedCursor = -1;
      } else {
        const clamped = Math.min(cursorIdx, series.length - 1);
        series = series.slice(0, clamped + 1);
        appliedCursor = clamped;
      }
    }
  }

  return { series, appliedCursor };
}

function computeMean(values) {
  let sum = 0;
  for (let i = 0; i < values.length; i++) {
    sum += values[i];
  }
  return sum / values.length;
}

function computeSampleStd(values, mean) {
  if (values.length < 2) return 0;
  let sqSum = 0;
  for (let i = 0; i < values.length; i++) {
    const diff = values[i] - mean;
    sqSum += diff * diff;
  }
  return Math.sqrt(sqSum / (values.length - 1));
}

function analyzeCandles(payload) {
  const {
    requestId,
    pair,
    interval,
    candles,
    mode = "LIVE",
    sessionId,
    cursor = null,
    config
  } = payload;

  const cfg = resolveConfig(config);
  const { series, appliedCursor } = prepareSeries(candles, mode, cursor);
  const nowMs = Date.now();
  const isHistory = String(mode || "").toUpperCase() === "HISTORY";

  const results = [];
  const summary = {
    spikeUp: 0,
    spikeDown: 0,
    normal: 0,
    skipInvalid: 0,
    gaps: 0,
    rvolQualifiedSpikes: 0
  };

  // Buffer segmen kontigu agar baseline tidak pernah ditarik melewati gap
  let segmentValidReturnHistory = []; // hanya log_return dari candle tertutup sebelumnya (strictly prior)
  let segmentValidVolumeHistory = []; // hanya volume dari candle tertutup sebelumnya (shift(1))
  let segmentValidCloseCount = 0;     // jumlah candle valid (close > 0) pada segmen kontigu saat ini
  let lastTfMs = parseDynamicTfMs(interval);

  for (let t = 0; t < series.length; t++) {
    if (!isJobActive(requestId, pair, sessionId)) {
      return null;
    }

    const curr = series[t];
    const prev = t > 0 ? series[t - 1] : null;
    let gapFlag = false;
    let expectedTfMs = lastTfMs;

    if (prev) {
      expectedTfMs = getExpectedTfMs(prev.t, interval);
      if (expectedTfMs !== null && Number.isFinite(expectedTfMs) && expectedTfMs > 0) {
        lastTfMs = expectedTfMs;
        if (curr.t - prev.t !== expectedTfMs) {
          gapFlag = true;
        }
      }
    }

    if (gapFlag) {
      summary.gaps++;
      // Reset seluruh baseline segmen agar tidak pernah melewati gap
      segmentValidReturnHistory = [];
      segmentValidVolumeHistory = [];
      segmentValidCloseCount = 0;
    }

    const validClose = Number.isFinite(curr.c) && curr.c > 0;
    const validPrevClose = Boolean(prev && Number.isFinite(prev.c) && prev.c > 0);
    const validVol = Number.isFinite(curr.v) && curr.v >= 0;

    // Pada mode LIVE, candle tertutup jika closeTime < nowMs (atau tidak memiliki closeTime)
    const isClosedCandle = isHistory || curr.closeTime === null || !Number.isFinite(curr.closeTime)
      ? true
      : curr.closeTime < nowMs;

    // log_return[t] = ln(close[t] / close[t-1]) untuk t >= 1 dalam segmen kontigu (tanpa melintasi gap)
    let logReturn = null;
    if (t >= 1 && !gapFlag && validClose && validPrevClose) {
      const r = Math.log(curr.c / prev.c);
      if (Number.isFinite(r)) {
        logReturn = r;
      }
    }

    // Baseline Z-Score strictly prior: [t - N, t - 1] tanpa menyertakan t
    let muPrior = null;
    let sdPrior = null;
    let zScore = null;
    let signal = "SKIP_INVALID";
    let skipReason = null;

    if (!validClose) {
      skipReason = "INVALID_CLOSE";
    } else if (gapFlag) {
      skipReason = "GAP_DETECTED";
    } else if (logReturn === null) {
      skipReason = "INVALID_RETURN";
    } else if (
      segmentValidCloseCount < cfg.windowN + 1 ||
      segmentValidReturnHistory.length < cfg.windowN
    ) {
      skipReason = "INSUFFICIENT_DATA";
    } else {
      const priorReturns = segmentValidReturnHistory.slice(-cfg.windowN);
      muPrior = computeMean(priorReturns);
      sdPrior = computeSampleStd(priorReturns, muPrior); // ddof = 1

      if (!Number.isFinite(sdPrior) || sdPrior === 0) {
        skipReason = "ZERO_STD";
      } else {
        zScore = (logReturn - muPrior) / sdPrior;
        if (!Number.isFinite(zScore)) {
          zScore = null;
          skipReason = "INVALID_ZSCORE";
        } else if (zScore >= cfg.zUp) {
          signal = "SPIKE_UP";
        } else if (zScore <= cfg.zDown) {
          signal = "SPIKE_DOWN";
        } else {
          signal = "NORMAL";
        }
      }
    }

    // RVOL strictly prior: window M volume sebelumnya (shift(1)), hanya qualifier
    let volMeanPrior = null;
    let rvol = null;
    let rvolQualified = false;
    if (!gapFlag && validVol && segmentValidVolumeHistory.length >= cfg.windowM) {
      const priorVolumes = segmentValidVolumeHistory.slice(-cfg.windowM);
      const meanV = computeMean(priorVolumes);
      if (Number.isFinite(meanV) && meanV > 0) {
        volMeanPrior = meanV;
        rvol = curr.v / meanV;
        rvolQualified = Number.isFinite(rvol) && rvol >= cfg.rvolMin;
      }
    }

    if (signal === "SPIKE_UP") {
      summary.spikeUp++;
      if (rvolQualified) summary.rvolQualifiedSpikes++;
    } else if (signal === "SPIKE_DOWN") {
      summary.spikeDown++;
      if (rvolQualified) summary.rvolQualifiedSpikes++;
    } else if (signal === "NORMAL") {
      summary.normal++;
    } else {
      summary.skipInvalid++;
    }

    results.push({
      t: curr.t,
      open_time: curr.t,
      close: curr.c,
      volume: validVol ? curr.v : null,
      tf_ms: expectedTfMs,
      gap_flag: gapFlag,
      log_return: logReturn,
      mu_prior: muPrior,
      sd_prior: sdPrior,
      z_score: zScore,
      vol_mean_prior: volMeanPrior,
      rvol,
      rvol_qualified: rvolQualified,
      signal,
      skip_reason: skipReason
    });

    // Setelah candle t selesai dievaluasi, baru masukkan ke baseline jika candle tertutup & valid
    if (validClose && isClosedCandle) {
      segmentValidCloseCount++;
      if (logReturn !== null) {
        segmentValidReturnHistory.push(logReturn);
        if (segmentValidReturnHistory.length > cfg.windowN) {
          segmentValidReturnHistory.shift();
        }
      }
      if (validVol) {
        segmentValidVolumeHistory.push(curr.v);
        if (segmentValidVolumeHistory.length > cfg.windowM) {
          segmentValidVolumeHistory.shift();
        }
      }
    } else if (!validClose) {
      // Jangan biarkan close <= 0 / NaN mencemari atau menjembatani return berikutnya
      segmentValidReturnHistory = [];
      segmentValidVolumeHistory = [];
      segmentValidCloseCount = 0;
    }
  }

  return {
    type: "ANOMALY_RESULT",
    requestId,
    pair,
    interval,
    mode,
    sessionId,
    cursor: appliedCursor,
    tf_ms: lastTfMs,
    config: cfg,
    totalCandles: series.length,
    results,
    latest: results.length ? results[results.length - 1] : null,
    summary
  };
}

self.addEventListener("message", (event) => {
  const data = event.data;
  if (!data || typeof data !== "object") return;

  if (data.type === "CANCEL" || data.type === "SET_ACTIVE") {
    const rid = parseRequestId(data.requestId);
    if (rid !== null && rid >= latestRequestId) {
      latestRequestId = rid;
      latestPair = data.pair !== undefined ? data.pair : null;
      latestSessionId = data.sessionId;
    }
    return;
  }

  const { requestId, pair, sessionId } = data;
  const rid = parseRequestId(requestId);
  if (rid !== null && rid < latestRequestId) {
    return;
  }

  if (rid !== null) {
    latestRequestId = rid;
  }
  latestPair = pair;
  latestSessionId = sessionId;

  const output = analyzeCandles(data);
  if (!output) return;
  if (!isJobActive(requestId, pair, sessionId)) return;

  self.postMessage(output);
});
