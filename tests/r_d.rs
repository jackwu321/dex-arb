//! [R-D] Review tests for `venue::hl` / `venue::hl_sign` (NOTES/review-D-hl-venue.md).
//!
//! Every expected value below comes from the Python ground truth:
//! * `float_to_wire`: hyperliquid-python-sdk `utils/signing.py` run with `scratchpad/pyvenv/bin/python -I`;
//! * `px_round`: venue_hl.py:182-190 copied verbatim and run with the same interpreter;
//! * `_info` / aiohttp `json()`: aiohttp 3.14.5 against a local `http.server` (see the review notes).

use entropy_arb_rs::config::{ConfVenueKind, VenueConf};
use entropy_arb_rs::venue::hl::HlVenue;
use entropy_arb_rs::venue::hl_sign::float_to_wire;
use entropy_arb_rs::venue::{Venue, VenueId};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn conf() -> VenueConf {
    VenueConf {
        key: "entropy".into(),
        kind: ConfVenueKind::Hl,
        label: "ENTROPY".into(),
        symbol: "TKN".into(),
        fee_bps: 0.1,
        maker_fee_bps: 0.0,
        cap_usd: 2450.0,
        orders_per_min: 60,
        hl_dex: "io".into(),
        hl_creds: None,
        lighter_profile: None,
        lighter_creds: None,
        var_wallet: None,
        var_ws_port: 0,
        var_rest_port: 0,
        var_cmd_port: 0,
        var_size_decimals: 0,
        var_max_slippage: 0.0,
    }
}

fn venue(base: &str) -> HlVenue {
    let http = entropy_arb_rs::venue::make_http_client().unwrap();
    HlVenue::new(VenueId::Entropy, conf(), base.to_string(), "ws://127.0.0.1:9/ws".into(), http, 5.0, true)
}

/// One-shot HTTP/1.1 server: every request gets `200` with the given Content-Type (None = header absent)
/// and body, then the connection closes.
async fn server(ctype: Option<&'static str>, body: &'static [u8]) -> String {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::task::spawn_local(async move {
        loop {
            let (mut sock, _) = match listener.accept().await {
                Ok(x) => x,
                Err(_) => return,
            };
            tokio::task::spawn_local(async move {
                let mut buf: Vec<u8> = Vec::new();
                let head_end = loop {
                    if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break i + 4;
                    }
                    let mut tmp = [0u8; 4096];
                    match sock.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                };
                let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                let clen: usize = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        if k.trim().eq_ignore_ascii_case("content-length") {
                            v.trim().parse().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                while buf.len() < head_end + clen {
                    let mut tmp = [0u8; 4096];
                    match sock.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
                let mut resp = b"HTTP/1.1 200 OK\r\n".to_vec();
                if let Some(ct) = ctype {
                    resp.extend_from_slice(format!("Content-Type: {ct}\r\n").as_bytes());
                }
                resp.extend_from_slice(format!("Content-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes());
                resp.extend_from_slice(body);
                let _ = sock.write_all(&resp).await;
                let _ = sock.shutdown().await;
            });
        }
    });
    format!("http://127.0.0.1:{port}")
}

async fn run_local<F: std::future::Future<Output = ()>>(f: F) {
    tokio::task::LocalSet::new().run_until(f).await
}

// =============================================================================================
// R-D-1: aiohttp `json()` checks the content type BEFORE returning None for an empty body
// =============================================================================================

/// aiohttp 3.14.5 (`client_reqrep.py` json()): `ctype = headers.get(CONTENT_TYPE, "").lower()`, regex check,
/// THEN `if not body.strip(): return None`. Python output for an empty 200 `text/plain` body:
/// `ContentTypeError 200, message='Attempt to decode JSON with unexpected mimetype: text/plain', url='…/info'`.
#[tokio::test(flavor = "current_thread")]
async fn r_d_info_empty_body_non_json_ctype_raises() {
    run_local(async {
        let base = server(Some("text/plain"), b"").await;
        let e = venue(&base).info(json!({"type": "userRole", "user": "0x0"})).await.unwrap_err();
        assert_eq!(e.class, "ContentTypeError");
        assert_eq!(
            e.msg,
            format!("200, message='Attempt to decode JSON with unexpected mimetype: text/plain', url='{base}/info'")
        );
    })
    .await
}

/// Missing Content-Type: Python prints the empty ctype (`...mimetype: '`), not `application/octet-stream`.
#[tokio::test(flavor = "current_thread")]
async fn r_d_info_missing_ctype_message() {
    run_local(async {
        let base = server(None, b"").await;
        let e = venue(&base).info(json!({"type": "exchangeStatus"})).await.unwrap_err();
        assert_eq!(e.class, "ContentTypeError");
        assert_eq!(e.msg, format!("200, message='Attempt to decode JSON with unexpected mimetype: ', url='{base}/info'"));
    })
    .await
}

/// The message carries the whole lower-cased header, parameters included.
#[tokio::test(flavor = "current_thread")]
async fn r_d_info_ctype_message_keeps_parameters() {
    run_local(async {
        let base = server(Some("text/html; charset=UTF-8"), b"<x>").await;
        let e = venue(&base).info(json!({"type": "exchangeStatus"})).await.unwrap_err();
        assert_eq!(e.class, "ContentTypeError");
        assert_eq!(
            e.msg,
            format!("200, message='Attempt to decode JSON with unexpected mimetype: text/html; charset=utf-8', url='{base}/info'")
        );
    })
    .await
}

/// `bytes.strip()` removes `\x0b` too: Python returns None for a JSON body of `"\x0b \n"`.
#[tokio::test(flavor = "current_thread")]
async fn r_d_info_vertical_tab_body_is_none() {
    run_local(async {
        let base = server(Some("application/json"), b"\x0b \n").await;
        assert_eq!(venue(&base).info(json!({"type": "exchangeStatus"})).await.unwrap(), Value::Null);
    })
    .await
}

// =============================================================================================
// R-D-2: float_to_wire applies the Decimal context precision (28 digits) in normalize()
// =============================================================================================

#[test]
fn r_d_float_to_wire_decimal_context_precision() {
    let cases: &[(f64, &str)] = &[
        (2f64.powi(100), "1267650600228229401496703205000"),
        (-(2f64.powi(100)), "-1267650600228229401496703205000"),
        (1.2345678901234566e28, "12345678901234566028553355260"),
        (1.5e29, "149999999999999995945819308000"),
        (1e29, "99999999999999991433150857220"),
        (2f64.powi(96), "79228162514264337593543950340"),
        // unchanged at <= 28 digits
        (1e28, "9999999999999999583119736832"),
        (123456789012345678901234567.0, "123456789012345678152597504"),
        (1.5391, "1.5391"),
        (1000.0, "1000"),
    ];
    for (x, want) in cases {
        assert_eq!(float_to_wire(*x).unwrap(), *want, "float_to_wire({x:e})");
    }
    let big = format!("1000000000000000052504760255{}", "0".repeat(273));
    assert_eq!(float_to_wire(1e300).unwrap(), big);
}

// =============================================================================================
// R-D-3: px_round of a tiny positive price is +0.0 (Python int 0 / f), never -0.0
// =============================================================================================

#[test]
fn r_d_px_round_tiny_is_positive_zero() {
    // before load_market: size_decimals 0 -> max_dec 6. Python: px_round(1e-16, True) -> 0.0 (sign +1.0)
    let v = venue("http://127.0.0.1:9");
    for px in [1e-16, 5e-16, 1e-15] {
        let up = v.px_round(px, true);
        assert_eq!(up.to_bits(), 0.0f64.to_bits(), "px_round({px:e}, True) = {up:?}");
        assert_eq!(float_to_wire(up).unwrap(), "0");
        let down = v.px_round(px, false);
        assert_eq!(down.to_bits(), 0.0f64.to_bits(), "px_round({px:e}, False) = {down:?}");
    }
}

/// Handoff (owner A, `pyfmt::px_round_grid`, shared with the Lighter venue): Python `math.ceil(..)` returns
/// an int, so `0 / f` is +0.0; the shared grid helper returns -0.0 for a tiny positive price. `hl.rs`
/// works around it locally; venue_lighter.py:321-324 has the same int semantics.
#[test]
fn r_d_handoff_px_round_grid_positive_zero() {
    let v = entropy_arb_rs::pyfmt::px_round_grid(1e-16, 6, true);
    assert_eq!(v.to_bits(), 0.0f64.to_bits(), "{v:?}");
}
