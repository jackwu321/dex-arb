//! [review E] Adversarial parity tests for `venue::lighter` / `venue::lighter_account`.
//!
//! Every expected value below comes from running the Python venue (`entropy_arb/venue_lighter.py`) on the
//! same inputs with stubbed SDK modules (scripts in the session scratchpad `re_py/`: `nan.py`,
//! `settle.py`, `acct.py`), plus CPython 3.12 for `asyncio.wait_for(fut, timeout=inf / 1e20)`.
//! Findings: NOTES/review-E-lighter-venue.md.

use async_trait::async_trait;
use entropy_arb_rs::clock;
use entropy_arb_rs::config::{ConfVenueKind, LighterCreds, LighterProfile, VenueConf};
use entropy_arb_rs::logfmt;
use entropy_arb_rs::venue::lighter::{LighterMarket, LighterSdk, LighterVenue, RespSendTx, RestGet, SdkError, TxTriple};
use entropy_arb_rs::venue::lighter_account::AccountOrdersShared;
use entropy_arb_rs::venue::lighter_ffi::CreateOrderArgs;
use entropy_arb_rs::venue::{LighterOptions, TerminalInfo, Venue, VenueError, VenueId};
use serde_json::{json, Value};
use std::cell::RefCell;
use std::future::Future;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::Duration;

fn run_paused<F: Future>(f: F) -> F::Output {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().expect("runtime");
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async move {
        clock::set_clock(clock::TestClock::new(1_762_300_000.0));
        logfmt::capture_start();
        let out = f.await;
        clock::reset_clock();
        out
    })
}

fn conf() -> VenueConf {
    VenueConf {
        key: "hedge".to_string(),
        kind: ConfVenueKind::Lighter,
        label: "LIGHTER".to_string(),
        symbol: "TKN".to_string(),
        fee_bps: 0.0,
        maker_fee_bps: 0.0,
        cap_usd: 2450.0,
        orders_per_min: 10,
        hl_dex: String::new(),
        hl_creds: None,
        lighter_profile: Some(LighterProfile {
            name: "mainnet".to_string(),
            api_url: "https://mainnet.zklighter.elliot.ai".to_string(),
            ws_url: "wss://mainnet.zklighter.elliot.ai/stream".to_string(),
            chain_id: 304,
        }),
        lighter_creds: Some(LighterCreds { account_index: Some(1), api_key_index: Some(4), api_private_key: None }),
        var_wallet: None,
        var_ws_port: 0,
        var_rest_port: 0,
        var_cmd_port: 0,
        var_size_decimals: 0,
        var_max_slippage: 0.0,
    }
}

fn venue(settle_timeout: f64) -> LighterVenue {
    let v = LighterVenue::new(VenueId::Hedge, conf(), reqwest::Client::new(), settle_timeout, LighterOptions { signer_lib: PathBuf::from("/nonexistent") });
    v.set_market(LighterMarket { market_id: 4097, price_decimals: 4, size_decimals: 2, min_base: 5.0, min_quote: 10.0, mmf: 0.05, liq_fee: 0.01 });
    v
}

/// SDK fake: every `create_order` is recorded and answered with HTTP 200 / code 200.
struct OkSdk {
    created: RefCell<Vec<CreateOrderArgs>>,
}

#[async_trait(?Send)]
impl LighterSdk for OkSdk {
    async fn create_order(&self, args: CreateOrderArgs) -> Result<TxTriple, SdkError> {
        self.created.borrow_mut().push(args);
        Ok((None, Some(RespSendTx::with_code(200, None)), None))
    }
    async fn update_leverage(&self, _m: i32, _mode: i32, _lev: u32) -> Result<TxTriple, SdkError> {
        Ok((None, Some(RespSendTx::with_code(200, None)), None))
    }
    async fn update_margin(&self, _m: i32, _usd: f64, _d: i32) -> Result<TxTriple, SdkError> {
        Ok((None, Some(RespSendTx::with_code(200, None)), None))
    }
    fn acknowledge_failure(&self, _k: i64) {}
    async fn hard_refresh_nonce(&self, _k: i64) -> Result<(), SdkError> {
        Ok(())
    }
    async fn root_status(&self) -> Result<(), SdkError> {
        Ok(())
    }
    fn create_auth_token(&self, _k: i64) -> Result<String, String> {
        Ok("tok".to_string())
    }
    async fn close(&self) {}
}

fn ok_sdk(v: &LighterVenue) -> Rc<OkSdk> {
    let s = Rc::new(OkSdk { created: RefCell::new(Vec::new()) });
    v.set_sdk(s.clone());
    s
}

fn ready_feed(v: &LighterVenue) -> Rc<AccountOrdersShared> {
    let f = AccountOrdersShared::new();
    f.ready.set();
    v.install_orders_feed(Some(Rc::clone(&f)));
    f
}

/// The stream settles coi 101 (5.00 @ 1.6001) `after` seconds from now.
fn settle_later(f: &Rc<AccountOrdersShared>, after: f64) {
    let f = Rc::clone(f);
    tokio::task::spawn_local(async move {
        tokio::time::sleep(Duration::from_secs_f64(after)).await;
        f.handle_orders(&json!({"orders": {"4097": [{"status": "filled", "client_order_index": 101, "filled_base_amount": "5.00", "filled_quote_amount": "8.0005"}]}}))
            .expect("parse");
    });
}

// ---------------------------------------------------------------------------------------------
// Finding E-R1: settle_timeout = inf (or any value too large for a Duration)
// ---------------------------------------------------------------------------------------------

/// Python: `asyncio.wait_for(fut, timeout=float("inf"))` waits until the stream settles the order:
/// `{'status': 'filled', 'filled_base': 5.0, 'avg_px': 1.6001, 'err': None, 'unresolved': False, 'coi': 101}`
/// (re_py/settle.py). Rust used to map a non-finite bound to 0 s -> immediate `timeout`, unresolved.
#[test]
fn r_e_settle_timeout_inf_waits_like_python() {
    run_paused(async {
        let v = venue(f64::INFINITY);
        let sdk = ok_sdk(&v);
        let f = ready_feed(&v);
        v.set_coi(100);
        settle_later(&f, 30.0);
        let r = v.send_taker(true, 5.0, 1.6001, false).await.expect("no raise");
        assert_eq!(sdk.created.borrow().len(), 1);
        assert_eq!((r.status.as_str(), r.filled_base, r.err.as_deref(), r.unresolved, r.coi), ("filled", 5.0, None, false, Some(101)));
        assert_eq!(r.avg_px, Some(8.0005 / 5.0));
        assert!(logfmt::capture_take_msgs().iter().all(|m| !m.contains("no settle confirmation")));
    });
}

/// Python: `wait_for(fut, timeout=1e20)` behaves like a (very) long wait (same result as above).
/// Rust used to PANIC in `Duration::from_secs_f64(1e20)` (overflow) inside the hedge path.
#[test]
fn r_e_settle_timeout_huge_does_not_panic() {
    run_paused(async {
        let v = venue(1e20);
        ok_sdk(&v);
        let f = ready_feed(&v);
        v.set_coi(100);
        settle_later(&f, 0.3);
        let r = v.send_taker(true, 5.0, 1.6001, false).await.expect("no raise");
        assert_eq!((r.status.as_str(), r.filled_base, r.unresolved, r.coi), ("filled", 5.0, false, Some(101)));
    });
}

/// Python `wait_for(fut, timeout=0)` / negative still times out at once (unchanged behaviour).
#[test]
fn r_e_settle_timeout_zero_still_times_out() {
    run_paused(async {
        let v = venue(0.0);
        ok_sdk(&v);
        let f = ready_feed(&v);
        v.set_coi(100);
        settle_later(&f, 0.3);
        let r = v.send_taker(true, 5.0, 1.6001, false).await.expect("no raise");
        assert_eq!((r.status.as_str(), r.unresolved, r.coi), ("timeout", true, Some(101)));
        assert_eq!(logfmt::capture_take_msgs(), vec!["[LIGHTER] no settle confirmation for coi 101 in 0.0s".to_string()]);
    });
}

// ---------------------------------------------------------------------------------------------
// Finding E-R2: non-finite qty / limit_px
// ---------------------------------------------------------------------------------------------

/// Python (re_py/nan.py): `int(round(qty * 10**sz))` / `int(round(limit_px * 10**px))` raise BEFORE
/// signing: nothing is sent, the coi is consumed and the waiter stays in `_pending`:
/// ```text
/// RAISED ValueError('cannot convert float NaN to integer') pending [101] calls 0 coi 101      (qty nan)
/// RAISED OverflowError('cannot convert float infinity to integer') pending [101] calls 0 coi 101  (px inf)
/// RAISED OverflowError('cannot convert float infinity to integer') pending [101] calls 0 coi 101  (qty inf)
/// RAISED ValueError('cannot convert float NaN to integer') pending [101] calls 0 coi 101      (px nan)
/// ```
/// Rust used to send an order with `base_amount = 0` (NaN) or a saturated/garbage price.
#[test]
fn r_e_nonfinite_qty_or_price_raises_like_python() {
    run_paused(async {
        let cases = [
            (f64::NAN, 0.5, "ValueError", "cannot convert float NaN to integer"),
            (5.0, f64::INFINITY, "OverflowError", "cannot convert float infinity to integer"),
            (f64::INFINITY, 0.5, "OverflowError", "cannot convert float infinity to integer"),
            (5.0, f64::NAN, "ValueError", "cannot convert float NaN to integer"),
        ];
        for (qty, px, class, msg) in cases {
            let v = venue(1.0);
            let sdk = ok_sdk(&v);
            let f = ready_feed(&v);
            v.set_coi(100);
            let e: VenueError = v.send_taker(true, qty, px, false).await.expect_err("raises");
            assert_eq!((e.class.as_str(), e.msg.as_str()), (class, msg), "qty={qty} px={px}");
            assert_eq!(e.py_repr(), format!("{class}('{msg}')"));
            assert!(sdk.created.borrow().is_empty(), "nothing signed or sent");
            assert_eq!(v.next_coi(), 102, "coi 101 was consumed");
            assert_eq!(f.pending.borrow().keys().copied().collect::<Vec<i64>>(), vec![101], "waiter left in _pending");
        }
    });
}

// ---------------------------------------------------------------------------------------------
// Finding E-R3: `{"accounts": [null, ...]}`
// ---------------------------------------------------------------------------------------------

struct AcctRest(Value);

#[async_trait(?Send)]
impl RestGet for AcctRest {
    async fn get(&self, _url: &str, _params: &[(&str, String)]) -> Result<Value, VenueError> {
        Ok(self.0.clone())
    }
}

/// Python (re_py/acct.py): `_account()` returns the first row as is, so a JSON null row is `None`:
/// `fetch_position` raises `RuntimeError('[LIGHTER] account not found')`, `fetch_equity` and
/// `fetch_margin` return None (the balance loop then sets `v.margin = None`). Rust used to raise
/// AttributeError("'NoneType' object has no attribute 'get'") from all three (margin kept stale).
#[test]
fn r_e_null_account_row_is_none() {
    run_paused(async {
        for body in [json!({"accounts": [null]}), json!({"accounts": [null, {"positions": [], "total_asset_value": "5"}]})] {
            let v = venue(1.0);
            v.set_rest(Rc::new(AcctRest(body)));
            let e = v.fetch_position().await.expect_err("raises");
            assert_eq!((e.class.as_str(), e.msg.as_str()), ("RuntimeError", "[LIGHTER] account not found"));
            assert_eq!(v.fetch_equity().await.expect("no raise"), None);
            assert_eq!(v.fetch_margin().await.expect("no raise"), None);
            assert_eq!(v.entry_px().await.expect("no raise"), None);
        }
    });
}

/// Control: the terminal info the stream produced in the settle tests is Python's dict.
#[test]
fn r_e_terminal_info_shape() {
    let f = AccountOrdersShared::new();
    f.handle_orders(&json!({"orders": {"4097": [{"status": "filled", "client_order_index": "101", "filled_base_amount": "5.00", "filled_quote_amount": "8.0005"}]}})).expect("parse");
    assert_eq!(f.late_settlement(101), Some(TerminalInfo { status: "filled".to_string(), filled_base: 5.0, filled_quote: 8.0005, avg_px: Some(8.0005 / 5.0) }));
}
