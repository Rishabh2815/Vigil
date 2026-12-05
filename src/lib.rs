//! Vigil: a streaming anomaly-detection time-series engine.
//!
//! Layers (bottom-up): `gorilla` (compression) → `wal` (durability) →
//! `detect` (online ML) → `engine` (sharded actors) → `http` (API) with
//! `metrics` threaded through everything.

pub mod config;
pub mod detect;
pub mod engine;
pub mod gorilla;
pub mod http;
pub mod metrics;
pub mod rng;
pub mod wal;

pub use config::Config;
pub use engine::{Engine, EngineError, Point, WriteResult};
