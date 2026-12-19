//! arb-core: pure decision/model core — zero I/O dependencies by design.
//! Determinism and tape parity are enforced by the crate graph: this crate
//! depends only on serde/serde_json.

pub mod book;
pub mod clock;
pub mod fees;
pub mod fill;
pub mod intent;
pub mod naked;
pub mod scan;
pub mod dec;
pub mod model;
pub mod quoter;
pub mod price_grid;
pub mod resolve;
pub mod roll;
pub mod risk;
