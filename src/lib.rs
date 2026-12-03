//! entropy-arb-rs: Rust port of the Entropy (HL builder dex `io`) <-> Lighter arbitrage engine.
//!
//! It started as a line-by-line port of a Python engine; doc comments still name the Python
//! `file:line` each item came from (that Python source is not part of this repository).
//!
//! Threading model (INDEX.md §2): ONE OS thread, tokio `current_thread` runtime + `LocalSet`. All engine
//! state is single-owner (`Rc<Engine>` + `RefCell`), never borrowed across an `.await`.
#![forbid(unsafe_op_in_unsafe_fn)]
// `unsafe` only in `venue/lighter_ffi.rs` (DESIGN §9.9), enforced: that module opts out with `allow`.
#![deny(unsafe_code)]
#![allow(clippy::too_many_arguments)]

// [A] numerics, logging, csv/json writers, asyncio-equivalent sync primitives, injectable clock
pub mod clock;
pub mod csvw;
pub mod logfmt;
pub mod pyfmt;
pub mod sync;

// [B] configuration, hard limits, sizing / weights / margin ledger
pub mod config;
pub mod limits;
pub mod sizing;

// [C] order book, depth walk, public book feeds
pub mod book;
pub mod feeds;

// [D]/[E] venues (trait in venue/mod.rs is architect-owned)
pub mod venue;

// [F]/[G] engine (struct + state in engine/mod.rs is architect-owned)
pub mod engine;

// Lead-lag directional arbitrage (independent module; opt-in via `lead_lag.enabled`)
pub mod lead_lag;

// [H] risk model, recorder, telemetry, shadow wrapper + mirror
pub mod recorder;
pub mod risk;
pub mod shadow;
pub mod telemetry;

/// `entropy_arb/__init__.py:3` `__version__` (nothing reads it; kept as a constant). risk-io.md §1.
pub const PY_VERSION: &str = "1.0.0";
