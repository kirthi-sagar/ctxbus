//! Shared-context primitives and the workspace-local event store.
//!
//! The embedding process is the trust boundary. Pass authenticated identities
//! from the transport, never an identity constructed from an envelope's claims.
pub mod acl;
pub mod canonical;
pub mod changelog;
pub mod conflict;
pub mod error;
pub mod hardware;
pub mod model;
pub mod ranker;
pub mod scrub;
pub mod snapshot;
pub mod store;

pub use error::{Error, Result};
pub use model::*;
pub use store::Store;
