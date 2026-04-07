use binance_candles::{parse_rest_candles, print_candle, Candle, SymbolState, TfAggregator, WsEnvelope};
use futures_util::StreamExt;
use serde_json::Value;
use std::collections::HashMap;
use tokio_tungstenite::connect_async;

// ── Main ──────────────────────────────────────────────────────────────────────
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    const SYMBOLS: &[&str] = &["BTCUSDT", "ETHUSDT"];
    const LIMIT: u32 = 60; // enough history for at least one full 15m window
    const INTERVAL: &str = "1m";

    let mut store: HashMap<String, SymbolState> = HashMap::new();

    // Higher-timeframe aggregators
    let tf_5m = TfAggregator::new(5);
    let tf_15m = TfAggregator::new(15);

    // ── 1. Preload historical candles via REST ────────────────────────────────
    let client = reqwest::Client::new();

    for &sym in SYMBOLS {
        let url = format!("https://api.binance.com/api/v3/klines?symbol={sym}&interval={INTERVAL}&limit={LIMIT}");

        let resp: Value = client.get(&url).send().await?.json().await?;
        let candles = parse_rest_candles(sym, &resp);

        let state = store.entry(sym.to_string()).or_insert_with(|| SymbolState::new(sym));

        println!("\n  ── {sym} ──");
        // Drop the last candle — Binance REST includes the still-open candle
        // which would otherwise duplicate when it closes on the WS feed.
        let closed = if candles.last().map_or(false, |_| true) {
            &candles[..candles.len() - 1]
        } else {
            &candles[..]
        };

        for c in closed {
            print_candle("HIST", &c.symbol, c.open_time, c.open, c.high, c.low, c.close, c.volume);
            state.push(c.clone());
        }
    }

    // ── 2. Connect to combined WebSocket stream ───────────────────────────────
    let streams: Vec<String> = SYMBOLS
        .iter()
        .map(|s| format!("{}@kline_{INTERVAL}", s.to_lowercase()))
        .collect();
    let ws_url = format!("wss://stream.binance.com:9443/stream?streams={}", streams.join("/"));

    println!("\n═══════════════════════════ LIVE (closed candles only) ═══════════════════════════\n");

    let (ws_stream, _) = connect_async(&ws_url).await?;
    let (_, mut read) = ws_stream.split();

    // ── 3. Event loop ─────────────────────────────────────────────────────────
    while let Some(msg) = read.next().await {
        let msg = match msg {
            Ok(m) => m,
            Err(e) => {
                eprintln!("[WS error] {e}");
                continue;
            }
        };

        // Only process text frames
        let text = match msg.into_text() {
            Ok(t) => t,
            Err(_) => continue,
        };

        let envelope: WsEnvelope = match serde_json::from_str(&text) {
            Ok(e) => e,
            Err(_) => continue,
        };

        let k = &envelope.data.k;

        // Only act on closed 1m candles
        if !k.x {
            continue;
        }

        let open: f64 = k.o.parse().unwrap_or(0.0);
        let high: f64 = k.h.parse().unwrap_or(0.0);
        let low: f64 = k.l.parse().unwrap_or(0.0);
        let close: f64 = k.c.parse().unwrap_or(0.0);
        let volume: f64 = k.v.parse().unwrap_or(0.0);

        let symbol = envelope.data.s.clone();

        let candle = Candle {
            symbol: symbol.clone(),
            open_time: k.t,
            open,
            high,
            low,
            close,
            volume,
        };

        let state = store.entry(symbol.clone()).or_insert_with(|| SymbolState::new(&symbol));

        state.push_dedup(candle);

        print_candle("LIVE", &symbol, k.t, open, high, low, close, volume);

        // ── 5-minute aggregation (last 3 candles) ────────────────────────
        {
            let candles_5m = tf_5m.build_n_from(state, 3);
            if let Some((_, pos, is_closed)) = tf_5m.build_from(state) {
                if is_closed {
                    println!("  [{symbol}  5m] ★ minute {pos}/5 — 5m candle CLOSED  {c}", c = candles_5m[0]);
                } else {
                    println!("  [{symbol}  5m]   minute {pos}/5 — partial close: {close:.4}");
                }
                // Compare current vs 2 candles ago if available
                if candles_5m.len() >= 3 {
                    let cur = &candles_5m[0];
                    let two_ago = &candles_5m[2];
                    println!(
                        "  [{symbol}  5m]   └─ close ({cc:.4}) vs 2_candles_ago ({tc:.4}){arrow}",
                        cc = cur.close,
                        tc = two_ago.close,
                        arrow = if cur.close > two_ago.close {
                            " ▲"
                        } else if cur.close < two_ago.close {
                            " ▼"
                        } else {
                            " ="
                        },
                    );
                }
            }
        }

        // ── 15-minute aggregation (last 3 candles + sub-candle access) ───
        {
            let candles_15m = tf_15m.build_n_from(state, 3);
            if let Some((_, pos, is_closed)) = tf_15m.build_from(state) {
                if is_closed {
                    println!("  [{symbol} 15m] ★ minute {pos}/15 — 15m candle CLOSED  {c}", c = candles_15m[0]);
                } else {
                    println!("  [{symbol} 15m]   minute {pos}/15 — partial close: {close:.4}");
                    // Sub-candle access: compare last two 1m candles inside
                    // the current partial 15m window
                    let w = &candles_15m[0].m1_window;
                    if w.len() >= 2 {
                        let newest = &w[w.len() - 1];
                        let prev = &w[w.len() - 2];
                        println!(
                            "  [{symbol} 15m]   └─ m1[{ni}].close ({nc:.4}) vs m1[{pi}].close ({pc:.4}){arrow}",
                            ni = w.len(),
                            pi = w.len() - 1,
                            nc = newest.close,
                            pc = prev.close,
                            arrow = if newest.close > prev.close {
                                " ▲"
                            } else if newest.close < prev.close {
                                " ▼"
                            } else {
                                " ="
                            },
                        );
                    }
                }
                // Compare current 15m candle vs 2 candles ago
                if candles_15m.len() >= 3 {
                    let cur = &candles_15m[0];
                    let two_ago = &candles_15m[2];
                    println!(
                        "  [{symbol} 15m]   └─ close ({cc:.4}) vs 2_candles_ago ({tc:.4}){arrow}",
                        cc = cur.close,
                        tc = two_ago.close,
                        arrow = if cur.close > two_ago.close {
                            " ▲"
                        } else if cur.close < two_ago.close {
                            " ▼"
                        } else {
                            " ="
                        },
                    );
                }
            }
        }
    }

    Ok(())
}
