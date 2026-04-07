use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::Value;
use std::fmt;
use std::time::UNIX_EPOCH;

pub struct TfCandle<'a> {
    pub symbol: &'a str,
    pub open_time: u64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,

    // 👇 this is your key requirement
    pub m1_window: &'a [Candle],
}

pub fn build_tf<'a>(symbol: &'a str, m1: &'a [Candle], window: usize, end_index: usize) -> Option<TfCandle<'a>> {
    if end_index + 1 < window {
        return None;
    }

    let slice = &m1[end_index + 1 - window..=end_index];

    let open = slice.first()?.open;
    let close = slice.last()?.close;

    let high = slice.iter().map(|c| c.high).fold(f64::MIN, f64::max);
    let low = slice.iter().map(|c| c.low).fold(f64::MAX, f64::min);
    let volume = slice.iter().map(|c| c.volume).sum();

    Some(TfCandle {
        symbol,
        open_time: slice.first()?.open_time,
        open,
        high,
        low,
        close,
        volume,
        m1_window: slice,
    })
}

// ── Symbol state: holds the 1m candle buffer for one symbol ───────────────────
pub struct SymbolState {
    pub symbol: String,
    pub candles: Vec<Candle>,
}

impl SymbolState {
    pub fn new(symbol: impl Into<String>) -> Self {
        Self {
            symbol: symbol.into(),
            candles: Vec::new(),
        }
    }

    pub fn push(&mut self, candle: Candle) {
        self.candles.push(candle);
    }

    /// Push only if `open_time` differs from the last candle already stored.
    /// This prevents the duplicate that Binance REST gives us (the still-open
    /// candle) from appearing twice once the WS feed closes it.
    pub fn push_dedup(&mut self, candle: Candle) {
        if self
            .candles
            .last()
            .map_or(true, |prev| prev.open_time != candle.open_time)
        {
            self.candles.push(candle);
        }
    }

    pub fn len(&self) -> usize {
        self.candles.len()
    }

    pub fn is_empty(&self) -> bool {
        self.candles.is_empty()
    }

    pub fn last(&self) -> Option<&Candle> {
        self.candles.last()
    }
}

// ── Timeframe aggregator ──────────────────────────────────────────────────────
pub struct TfAggregator {
    pub tf_minutes: usize,
    pub label: String,
}

impl TfAggregator {
    pub fn new(tf_minutes: usize) -> Self {
        Self {
            tf_minutes,
            label: format!("{}m", tf_minutes),
        }
    }

    /// Given a 1m candle's open_time (ms), return (1-based position in the
    /// higher-timeframe window, whether that position is the final minute).
    pub fn position_of(&self, open_time_ms: u64) -> (usize, bool) {
        let minute = (open_time_ms / 60_000) as usize;
        let pos = (minute % self.tf_minutes) + 1; // 1-based
        (pos, pos == self.tf_minutes)
    }

    /// Build the (possibly partial) higher-timeframe candle that ends at the
    /// most recent 1m candle in `state`.
    ///
    /// Returns `(TfCandle, 1-based position, is_closed)`.
    pub fn build_from<'a>(&self, state: &'a SymbolState) -> Option<(TfCandle<'a>, usize, bool)> {
        let last = state.candles.last()?;
        let (pos, closed) = self.position_of(last.open_time);
        let end_index = state.candles.len() - 1;
        let candle = build_tf(&state.symbol, &state.candles, pos, end_index)?;
        Some((candle, pos, closed))
    }

    /// Build the last `count` higher-timeframe candles (newest first).
    ///
    /// `result[0]` is the current (possibly partial) candle.
    /// `result[1..]` are previous fully-closed candles.
    ///
    /// ```text
    /// let c = tf_15m.build_n_from(&state, 3);
    /// // c[0]  current partial 15m candle
    /// // c[1]  previous complete 15m candle
    /// // c[2]  two 15m candles ago
    /// // c[0].close > c[2].close
    /// // c[0].m1_window[3] > c[0].m1_window[4]
    /// ```
    pub fn build_n_from<'a>(&self, state: &'a SymbolState, count: usize) -> Vec<TfCandle<'a>> {
        if count == 0 || state.candles.is_empty() {
            return Vec::new();
        }

        let mut result = Vec::with_capacity(count);
        let last = match state.candles.last() {
            Some(c) => c,
            None => return result,
        };

        let (pos, _) = self.position_of(last.open_time);
        let mut end = state.candles.len() - 1;

        // First: current (possibly partial) candle, window = pos
        if let Some(c) = build_tf(&state.symbol, &state.candles, pos, end) {
            result.push(c);
        } else {
            return result;
        }

        // Step back past the current partial window
        if end >= pos {
            end -= pos;
        } else {
            return result;
        }

        // Then walk backwards through complete candles
        for _ in 1..count {
            if let Some(c) = build_tf(&state.symbol, &state.candles, self.tf_minutes, end) {
                result.push(c);
                if end >= self.tf_minutes {
                    end -= self.tf_minutes;
                } else {
                    break;
                }
            } else {
                break;
            }
        }

        result
    }
}

// ── Display for TfCandle ──────────────────────────────────────────────────────
impl<'a> fmt::Display for TfCandle<'a> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ts = ms_to_dt(self.open_time).format("%Y-%m-%d %H:%M UTC");
        write!(
            f,
            "{sym:>8} {ts}  O:{o:>12.4} H:{h:>12.4} L:{l:>12.4} C:{c:>12.4} V:{v:>14.4}",
            sym = self.symbol,
            o = self.open,
            h = self.high,
            l = self.low,
            c = self.close,
            v = self.volume,
        )
    }
}

#[derive(Debug, Clone)]
pub struct Candle {
    pub symbol: String,
    pub open_time: u64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

// ── WebSocket kline event ─────────────────────────────────────────────────────
#[derive(Debug, Deserialize)]
pub struct WsEnvelope {
    pub stream: String, // stream name, e.g. "btcusdt@kline_1m"
    pub data: WsData,   // actual event payload
}

#[derive(Debug, Deserialize)]
pub struct WsData {
    #[serde(rename = "E")]
    pub e: u64, // event time (milliseconds since epoch)
    pub s: String,  // symbol, e.g. "BTCUSDT"
    pub k: WsKline, // kline (candlestick) data
}

#[derive(Debug, Deserialize)]
pub struct WsKline {
    pub t: u64,    // open time of the candle (ms since epoch)
    pub o: String, // open price
    pub h: String, // high price
    pub l: String, // low price
    pub c: String, // close price
    pub v: String, // volume
    /// true when this is the final tick for a closed candle
    pub x: bool, // is this candle closed/final
}

// ── Formatting helpers ────────────────────────────────────────────────────────
fn ms_to_dt(ms: u64) -> DateTime<Utc> {
    DateTime::<Utc>::from(UNIX_EPOCH + std::time::Duration::from_millis(ms))
}

pub fn print_candle(
    label: &str,
    symbol: &str,
    open_time: u64,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
) {
    let ts = ms_to_dt(open_time).format("%Y-%m-%d %H:%M UTC");
    println!(
        "[{label}] {symbol:>8}  {ts}  \
         O:{open:>12.4}  H:{high:>12.4}  L:{low:>12.4}  C:{close:>12.4}  V:{volume:>14.4}"
    );
}

pub fn parse_rest_candles(symbol: &str, raw: &Value) -> Vec<Candle> {
    raw.as_array()
        .unwrap_or(&vec![])
        .iter()
        .filter_map(|row| {
            let r = row.as_array()?;
            Some(Candle {
                symbol: symbol.to_string(),
                open_time: r[0].as_u64()?,
                open: r[1].as_str()?.parse().ok()?,
                high: r[2].as_str()?.parse().ok()?,
                low: r[3].as_str()?.parse().ok()?,
                close: r[4].as_str()?.parse().ok()?,
                volume: r[5].as_str()?.parse().ok()?,
            })
        })
        .collect()
}
