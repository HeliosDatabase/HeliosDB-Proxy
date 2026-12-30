//! Unified backend catalog & metadata service.
//!
//! Serves both:
//! - In-band query & edge cache dependency resolution (`src/server/cache_deps.rs`),
//!   via [`ResolverQuery`], [`ResolverParser`], and [`UnsupportedTracker`].
//! - Out-of-band [`BackendClient`](crate::backend::BackendClient) introspection
//!   for schema-routing auto-discovery, GraphQL gateway introspection, and
//!   gateway result-cache dependency resolution, via [`discover_catalog`],
//!   [`read_catalog`], and [`resolve_relation_dependencies`].

#[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
pub mod deps;
#[cfg(any(feature = "schema-routing", feature = "graphql-gateway"))]
pub mod snapshot;
pub mod unsupported;

#[cfg(all(test, any(feature = "query-cache", feature = "edge-proxy")))]
pub use deps::{resolve_relation_dependencies, RESOLVER_COLUMNS, RESOLVER_TAG};
#[cfg(any(feature = "query-cache", feature = "edge-proxy"))]
pub use deps::{resolve_relation_dependencies_with, Resolution, ResolverQuery, ResolverReply};
#[cfg(any(feature = "schema-routing", feature = "graphql-gateway"))]
pub use snapshot::{
    discover_catalog, is_vector_type, CatalogColumn, CatalogParts, CatalogScope, CatalogSnapshot,
    CatalogTable, RelationKinds, TableMeta,
};
#[cfg(any(
    feature = "query-cache",
    feature = "edge-proxy",
    feature = "schema-routing",
    feature = "graphql-gateway"
))]
pub use unsupported::CatalogError;
pub use unsupported::{error_sqlstate, is_unsupported_sqlstate, UnsupportedTracker};

/// Maximum byte length of a PostgreSQL identifier (`NAMEDATALEN - 1`).
#[cfg(any(
    feature = "query-cache",
    feature = "edge-proxy",
    feature = "schema-routing",
    feature = "graphql-gateway"
))]
pub const MAX_IDENTIFIER_BYTES: usize = 63;

/// Normalize a relation identifier (`relname` or unquoted/unescaped identifier
/// text) into the canonical write-generation / dependency key shared across all
/// proxy caches: truncated to 63 bytes on a UTF-8 character boundary and
/// converted to lowercase.
#[cfg(any(
    feature = "query-cache",
    feature = "edge-proxy",
    feature = "schema-routing",
    feature = "graphql-gateway"
))]
pub fn dependency_name(name: &str) -> String {
    let truncated = if name.len() <= MAX_IDENTIFIER_BYTES {
        name
    } else {
        let mut end = MAX_IDENTIFIER_BYTES;
        while !name.is_char_boundary(end) {
            end -= 1;
        }
        &name[..end]
    };
    truncated.to_lowercase()
}
