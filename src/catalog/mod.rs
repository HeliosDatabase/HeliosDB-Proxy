//! Unified backend catalog & metadata service.
//!
//! Serves both:
//! - In-band query & edge cache dependency resolution (`src/server/cache_deps.rs`),
//!   via [`ResolverQuery`], [`ResolverParser`], and [`UnsupportedTracker`].
//! - Out-of-band [`BackendClient`](crate::backend::BackendClient) introspection
//!   for schema-routing auto-discovery, GraphQL gateway introspection, and
//!   gateway result-cache dependency resolution, via [`discover_catalog`],
//!   [`read_catalog`], and [`resolve_relation_dependencies`].

pub mod deps;
pub mod snapshot;
pub mod unsupported;

pub use deps::{
    resolve_relation_dependencies, resolve_relation_dependencies_with, Resolution, ResolverParser,
    ResolverQuery, ResolverReply, FIRST_NORMAL_OBJECT_ID, RESOLVER_COLUMNS, RESOLVER_TAG,
};
pub use snapshot::{
    discover_catalog, escape_literal, is_vector_index, is_vector_type, read_catalog, CatalogColumn,
    CatalogError, CatalogForeignKey, CatalogIndex, CatalogParts, CatalogScope, CatalogSnapshot,
    CatalogTable, ColumnMeta, ForeignKeyMeta, IndexMeta, RelationKind, RelationKinds, TableMeta,
};
pub use unsupported::{
    error_sqlstate, is_unsupported_sqlstate, UnsupportedBackend, UnsupportedTracker,
};

/// Maximum byte length of a PostgreSQL identifier (`NAMEDATALEN - 1`).
pub const MAX_IDENTIFIER_BYTES: usize = 63;

/// Normalize a relation identifier (`relname` or unquoted/unescaped identifier
/// text) into the canonical write-generation / dependency key shared across all
/// proxy caches: truncated to 63 bytes on a UTF-8 character boundary and
/// converted to lowercase.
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
