//! GraphQL Engine
//!
//! Parses GraphQL documents (queries, opt-in mutations, fragments, variables,
//! and standard `__schema`/`__type` introspection), validates them against the
//! live [`SchemaSnapshot`], generates parameterized SQL with batched `IN ($1, …)`
//! foreign-key resolution (zero N+1), executes through [`GatewayPolicy`] and
//! [`GatewayResultCache`], and shapes deterministically typed JSON responses.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use super::introspector::{
    root_query_names, FieldType, GraphQLSchema, MutationKind, SchemaIntrospector, TableDefinition,
};
use super::parser::{bind_document, parse_raw_document, parse_standalone_value, RawDocument};
use super::sql_generator::FilterOperator;
use super::{
    to_camel_case, to_pascal_case, to_snake_case, ErrorCode, ExecutionContext, GraphQLConfig,
    GraphQLMetrics, GraphQLScalar, OperationType, QueryValidator,
};
use crate::backend::ParamValue;

/// `ExecutionContext.metadata` key carrying an optional verified `X-Helios-Min-LSN`.
pub(crate) const MIN_LSN_METADATA_KEY: &str = "helios.min_lsn";

/// GraphQL request
#[derive(Debug, Clone)]
pub struct GraphQLRequest {
    /// GraphQL query string
    pub query: String,
    /// Operation name (for multi-operation documents)
    pub operation_name: Option<String>,
    /// Query variables
    pub variables: Option<HashMap<String, serde_json::Value>>,
    /// Extensions
    pub extensions: Option<HashMap<String, serde_json::Value>>,
}

impl GraphQLRequest {
    /// Create a new GraphQL request
    pub fn new(query: impl Into<String>) -> Self {
        Self {
            query: query.into(),
            operation_name: None,
            variables: None,
            extensions: None,
        }
    }

    /// Parse `query`, `operationName`, `variables`, and `extensions` from a JSON HTTP body.
    pub fn from_json_body(req: &serde_json::Value) -> Result<Self, GraphQLError> {
        let query = req
            .get("query")
            .and_then(|q| q.as_str())
            .unwrap_or("")
            .trim();
        if query.is_empty() {
            return Err(GraphQLError::parse_error("missing 'query'"));
        }
        let operation_name = match req.get("operationName") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(s)) => {
                let trimmed = s.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_string())
            }
            Some(_) => {
                return Err(GraphQLError::parse_error(
                    "'operationName' must be a string or null",
                ));
            }
        };
        let variables = match req.get("variables") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::Object(map)) => {
                Some(map.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            }
            Some(serde_json::Value::String(s)) if s.trim().is_empty() => None,
            Some(serde_json::Value::String(s)) => {
                let parsed: serde_json::Value = serde_json::from_str(s).map_err(|e| {
                    GraphQLError::parse_error(format!("invalid 'variables' JSON string: {e}"))
                })?;
                match parsed {
                    serde_json::Value::Null => None,
                    serde_json::Value::Object(map) => Some(map.into_iter().collect()),
                    _ => {
                        return Err(GraphQLError::parse_error(
                            "'variables' must be a JSON object or null",
                        ));
                    }
                }
            }
            Some(_) => {
                return Err(GraphQLError::parse_error(
                    "'variables' must be a JSON object or null",
                ));
            }
        };
        let extensions = req
            .get("extensions")
            .and_then(|v| v.as_object())
            .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect());

        Ok(Self {
            query: query.to_string(),
            operation_name,
            variables,
            extensions,
        })
    }

    /// Set operation name
    pub fn with_operation(mut self, name: impl Into<String>) -> Self {
        self.operation_name = Some(name.into());
        self
    }

    /// Set variables
    pub fn with_variables(mut self, vars: HashMap<String, serde_json::Value>) -> Self {
        self.variables = Some(vars);
        self
    }

    /// Add a variable
    pub fn var(mut self, name: impl Into<String>, value: impl Into<serde_json::Value>) -> Self {
        let vars = self.variables.get_or_insert_with(HashMap::new);
        vars.insert(name.into(), value.into());
        self
    }
}

/// GraphQL response
#[derive(Debug, Clone)]
pub struct GraphQLResponse {
    /// Response data
    pub data: Option<serde_json::Value>,
    /// Errors
    pub errors: Option<Vec<GraphQLError>>,
    /// Extensions (timing, cache, etc.)
    pub extensions: Option<HashMap<String, serde_json::Value>>,
}

impl GraphQLResponse {
    /// Create a successful response
    pub fn success(data: serde_json::Value) -> Self {
        Self {
            data: Some(data),
            errors: None,
            extensions: None,
        }
    }

    /// Create an error response
    pub fn error(error: GraphQLError) -> Self {
        Self {
            data: None,
            errors: Some(vec![error]),
            extensions: None,
        }
    }

    /// Create a response with multiple errors
    pub fn errors(errors: Vec<GraphQLError>) -> Self {
        Self {
            data: None,
            errors: Some(errors),
            extensions: None,
        }
    }

    /// Add extension data
    pub fn with_extension(mut self, key: impl Into<String>, value: serde_json::Value) -> Self {
        let extensions = self.extensions.get_or_insert_with(HashMap::new);
        extensions.insert(key.into(), value);
        self
    }

    /// Check if the response has errors
    pub fn has_errors(&self) -> bool {
        self.errors.as_ref().map(|e| !e.is_empty()).unwrap_or(false)
    }

    /// Convert to JSON
    pub fn to_json(&self) -> serde_json::Value {
        let mut result = serde_json::Map::new();

        if let Some(ref data) = self.data {
            result.insert("data".to_string(), data.clone());
        }

        if let Some(ref errors) = self.errors {
            let error_array: Vec<_> = errors.iter().map(|e| e.to_json()).collect();
            result.insert("errors".to_string(), serde_json::Value::Array(error_array));
        }

        if let Some(ref extensions) = self.extensions {
            result.insert(
                "extensions".to_string(),
                serde_json::Value::Object(
                    extensions
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                ),
            );
        }

        serde_json::Value::Object(result)
    }
}

/// GraphQL error
#[derive(Debug, Clone)]
pub struct GraphQLError {
    /// Error message
    pub message: String,
    /// Error locations in the query
    pub locations: Option<Vec<ErrorLocation>>,
    /// Path to the field that caused the error
    pub path: Option<Vec<PathSegment>>,
    /// Error extensions
    pub extensions: Option<Box<HashMap<String, serde_json::Value>>>,
    /// Error code
    pub code: ErrorCode,
}

impl GraphQLError {
    /// Create a new error
    pub fn new(message: impl Into<String>, code: ErrorCode) -> Self {
        Self {
            message: message.into(),
            locations: None,
            path: None,
            extensions: None,
            code,
        }
    }

    /// Create a parse error
    pub fn parse_error(message: impl Into<String>) -> Self {
        Self::new(message, ErrorCode::ParseError)
    }

    /// Create a validation error
    pub fn validation_error(message: impl Into<String>) -> Self {
        Self::new(message, ErrorCode::ValidationError)
    }

    /// Create an authorization error
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(message, ErrorCode::Unauthorized)
    }

    /// Create a not found error
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(message, ErrorCode::NotFound)
    }

    /// Create an internal error
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(message, ErrorCode::InternalError)
    }

    /// Set location
    pub fn with_location(mut self, line: u32, column: u32) -> Self {
        self.locations = Some(vec![ErrorLocation { line, column }]);
        self
    }

    /// Set path
    pub fn with_path(mut self, path: Vec<PathSegment>) -> Self {
        self.path = Some(path);
        self
    }

    /// Add extension
    pub fn with_extension(mut self, key: impl Into<String>, value: serde_json::Value) -> Self {
        let extensions = self
            .extensions
            .get_or_insert_with(|| Box::new(HashMap::new()));
        extensions.insert(key.into(), value);
        self
    }

    /// Convert to JSON
    pub fn to_json(&self) -> serde_json::Value {
        let mut result = serde_json::Map::new();
        result.insert(
            "message".to_string(),
            serde_json::Value::String(self.message.clone()),
        );

        if let Some(ref locations) = self.locations {
            let loc_array: Vec<_> = locations
                .iter()
                .map(|l| {
                    let mut loc = serde_json::Map::new();
                    loc.insert("line".to_string(), serde_json::Value::Number(l.line.into()));
                    loc.insert(
                        "column".to_string(),
                        serde_json::Value::Number(l.column.into()),
                    );
                    serde_json::Value::Object(loc)
                })
                .collect();
            result.insert("locations".to_string(), serde_json::Value::Array(loc_array));
        }

        if let Some(ref path) = self.path {
            let path_array: Vec<_> = path.iter().map(|s| s.to_json()).collect();
            result.insert("path".to_string(), serde_json::Value::Array(path_array));
        }

        let mut extensions = self.extensions.as_deref().cloned().unwrap_or_default();
        let code = if matches!(self.code, ErrorCode::ResultTooLarge) {
            "RESULT_TOO_LARGE".to_string()
        } else {
            format!("{:?}", self.code)
        };
        extensions.insert("code".to_string(), serde_json::Value::String(code));
        result.insert(
            "extensions".to_string(),
            serde_json::Value::Object(extensions.into_iter().collect()),
        );

        serde_json::Value::Object(result)
    }
}

impl std::fmt::Display for GraphQLError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for GraphQLError {}

/// Error location in the GraphQL document
#[derive(Debug, Clone, Copy)]
pub struct ErrorLocation {
    /// Line number (1-based)
    pub line: u32,
    /// Column number (1-based)
    pub column: u32,
}

/// Path segment (field name or array index)
#[derive(Debug, Clone)]
pub enum PathSegment {
    /// Field name
    Field(String),
    /// Array index
    Index(usize),
}

impl PathSegment {
    /// Convert to JSON value
    pub fn to_json(&self) -> serde_json::Value {
        match self {
            PathSegment::Field(name) => serde_json::Value::String(name.clone()),
            PathSegment::Index(idx) => serde_json::Value::Number((*idx).into()),
        }
    }
}

/// Parsed GraphQL document
#[derive(Debug, Clone)]
pub struct ParsedDocument {
    /// Operation type
    pub operation_type: OperationType,
    /// Operation name
    pub operation_name: Option<String>,
    /// Selection set
    pub selections: Vec<ParsedSelection>,
    /// Variable definitions
    pub variable_definitions: Vec<VariableDefinition>,
    /// Fragment definitions
    pub fragments: HashMap<String, FragmentDefinition>,
}

/// Parsed field selection
#[derive(Debug, Clone)]
pub struct ParsedSelection {
    /// Field name
    pub name: String,
    /// Alias
    pub alias: Option<String>,
    /// Arguments
    pub arguments: HashMap<String, serde_json::Value>,
    /// Nested selections
    pub selections: Vec<ParsedSelection>,
    /// Directives
    pub directives: Vec<Directive>,
}

impl ParsedSelection {
    /// Get the response key (alias or name)
    pub fn response_key(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.name)
    }
}

/// Variable definition
#[derive(Debug, Clone)]
pub struct VariableDefinition {
    /// Variable name (without $)
    pub name: String,
    /// Type string
    pub var_type: String,
    /// Default value
    pub default_value: Option<serde_json::Value>,
}

/// Fragment definition
#[derive(Debug, Clone)]
pub struct FragmentDefinition {
    /// Fragment name
    pub name: String,
    /// Type condition
    pub type_condition: String,
    /// Selections
    pub selections: Vec<ParsedSelection>,
}

/// GraphQL directive
#[derive(Debug, Clone)]
pub struct Directive {
    /// Directive name
    pub name: String,
    /// Arguments
    pub arguments: HashMap<String, serde_json::Value>,
}

/// Result caps on one backend query (`[graphql_gateway] max_result_rows` / `max_result_bytes`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResultCaps {
    pub max_rows: usize,
    pub max_bytes: usize,
}

impl Default for ResultCaps {
    fn default() -> Self {
        Self {
            max_rows: crate::config::default_gateway_max_result_rows(),
            max_bytes: crate::config::default_gateway_max_result_bytes(),
        }
    }
}

/// Metadata for one exposed SQL table in [`SchemaSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableInfo {
    /// Qualified or unqualified SQL relation name (`orders`, `public.orders`).
    pub sql_name: String,
    /// Primary-key SQL column names.
    pub primary_key: Vec<String>,
    /// Deterministic SQL-column-to-GraphQL-scalar map across ALL exposed columns
    /// of the table (used by `run_select` and FK child `IN ($1)` binding).
    pub column_types: HashMap<String, GraphQLScalar>,
    /// Column metadata for insert/update validation.
    pub columns: Vec<ColumnRule>,
}

/// Column nullability/default metadata used when validating mutations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnRule {
    pub sql_name: String,
    pub graphql_name: String,
    pub scalar: GraphQLScalar,
    pub nullable: bool,
    pub has_default: bool,
    pub is_auto_pk: bool,
}

/// Immutable, atomically swapped schema + table mapping snapshot.
#[derive(Debug)]
pub struct SchemaSnapshot {
    /// GraphQL schema.
    pub schema: Arc<GraphQLSchema>,
    /// Table metadata keyed by GraphQL type name (`Orders`, `Users`).
    pub tables: HashMap<String, TableInfo>,
    /// Monotonic generation bumped on every schema swap.
    pub generation: u64,
}

impl SchemaSnapshot {
    /// Build a snapshot from an already-constructed [`GraphQLSchema`].
    pub fn from_schema(schema: GraphQLSchema, generation: u64) -> Self {
        let tables = schema
            .types
            .iter()
            .filter_map(|t| {
                let table = t.table_name.clone()?;
                let mut column_types = HashMap::new();
                let mut columns = Vec::new();
                for f in &t.fields {
                    if let FieldType::Scalar(s) = &f.graphql_type {
                        let col = f.column_name.clone().unwrap_or_else(|| f.name.clone());
                        column_types.insert(col.clone(), s.clone());
                        columns.push(ColumnRule {
                            sql_name: col,
                            graphql_name: f.name.clone(),
                            scalar: s.clone(),
                            nullable: f.nullable,
                            has_default: false,
                            is_auto_pk: false,
                        });
                    }
                }
                let primary_key = t
                    .get_field("id")
                    .and_then(|f| f.column_name.clone().or_else(|| Some(f.name.clone())))
                    .into_iter()
                    .collect();
                Some((
                    t.name.clone(),
                    TableInfo {
                        sql_name: table,
                        primary_key,
                        column_types,
                        columns,
                    },
                ))
            })
            .collect();
        Self {
            schema: Arc::new(schema),
            tables,
            generation,
        }
    }

    /// Build a snapshot from [`TableDefinition`]s, omitting `Mutation` when `read_only = true`.
    pub fn from_tables_with_mode(
        tables: &[TableDefinition],
        generation: u64,
        read_only: bool,
    ) -> Self {
        let introspector = SchemaIntrospector::new().with_mutations(!read_only);
        let schema = introspector.build_schema(tables);
        let mut snapshot = Self::from_schema(schema, generation);
        for table in tables {
            let type_name = to_pascal_case(&table.name);
            if let Some(info) = snapshot.tables.get_mut(&type_name) {
                info.sql_name = table.sql_name();
                info.primary_key = table
                    .columns
                    .iter()
                    .filter(|c| c.is_primary_key)
                    .map(|c| c.name.clone())
                    .collect();
                info.column_types.clear();
                info.columns.clear();
                for col in &table.columns {
                    let scalar = GraphQLScalar::from_sql_type(&col.data_type);
                    info.column_types.insert(col.name.clone(), scalar.clone());
                    info.columns.push(ColumnRule {
                        sql_name: col.name.clone(),
                        graphql_name: to_camel_case(&col.name),
                        scalar,
                        nullable: col.nullable,
                        has_default: col.has_default,
                        is_auto_pk: col.is_primary_key
                            && col.data_type.to_ascii_lowercase().contains("serial"),
                    });
                }
            }
        }
        snapshot
    }
}

/// Bounded FIFO cache of parsed [`RawDocument`]s (variable binding and
/// `authorize` always run per request after lookup!).
#[derive(Debug, Default)]
struct ParsedDocCache {
    docs: HashMap<String, Arc<RawDocument>>,
    order: VecDeque<String>,
}

/// GraphQL Engine
pub struct GraphQLEngine {
    config: Arc<GraphQLConfig>,
    initial_schema: Arc<GraphQLSchema>,
    snapshot: arc_swap::ArcSwap<SchemaSnapshot>,
    read_only: bool,
    validator: QueryValidator,
    metrics: Arc<GraphQLMetrics>,
    backend: Option<crate::backend::BackendConfig>,
    pool: Option<crate::gateway_pool::SharedBackendPool>,
    policy: Option<crate::gateway_policy::SharedGatewayPolicy>,
    result_caps: ResultCaps,
    #[cfg(feature = "query-cache")]
    result_cache: Option<crate::gateway_cache::GatewayResultCache>,
    parsed_docs: parking_lot::Mutex<ParsedDocCache>,
}

impl std::fmt::Debug for GraphQLEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphQLEngine")
            .field("generation", &self.snapshot.load().generation)
            .field("read_only", &self.read_only)
            .field("backend", &self.backend.as_ref().map(|b| b.address()))
            .field("result_caps", &self.result_caps)
            .finish()
    }
}

impl GraphQLEngine {
    /// Create a new GraphQL engine over `schema`.
    pub fn new(config: GraphQLConfig, schema: GraphQLSchema) -> Self {
        let read_only = schema.mutations.is_empty();
        Self::with_snapshot(config, SchemaSnapshot::from_schema(schema, 0), read_only)
    }

    /// Create a new GraphQL engine over `tables` (`read_only = true` default).
    pub fn from_tables(config: GraphQLConfig, tables: &[TableDefinition]) -> Self {
        Self::from_tables_with_mode(config, tables, true)
    }

    /// Create a new GraphQL engine over `tables` with explicit `read_only` mode.
    pub fn from_tables_with_mode(
        config: GraphQLConfig,
        tables: &[TableDefinition],
        read_only: bool,
    ) -> Self {
        Self::with_snapshot(
            config,
            SchemaSnapshot::from_tables_with_mode(tables, 0, read_only),
            read_only,
        )
    }

    fn with_snapshot(config: GraphQLConfig, snapshot: SchemaSnapshot, read_only: bool) -> Self {
        let config = Arc::new(config);
        let initial_schema = snapshot.schema.clone();
        Self {
            validator: QueryValidator::new(config.clone()),
            metrics: Arc::new(GraphQLMetrics::new()),
            config,
            initial_schema,
            snapshot: arc_swap::ArcSwap::from_pointee(snapshot),
            read_only,
            backend: None,
            pool: None,
            policy: None,
            result_caps: ResultCaps::default(),
            #[cfg(feature = "query-cache")]
            result_cache: None,
            parsed_docs: parking_lot::Mutex::new(ParsedDocCache::default()),
        }
    }

    /// Configure whether mutations are rejected (`read_only = true`).
    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Atomically swap the live schema with a new one built from `tables`.
    pub fn set_tables(&self, tables: &[TableDefinition]) {
        let generation = self.snapshot.load().generation + 1;
        self.snapshot
            .store(Arc::new(SchemaSnapshot::from_tables_with_mode(
                tables,
                generation,
                self.read_only,
            )));
    }

    /// Current schema generation.
    pub fn generation(&self) -> u64 {
        self.snapshot.load().generation
    }

    /// Cap the rows and cell bytes one backend query may return.
    pub fn with_result_caps(mut self, max_rows: usize, max_bytes: usize) -> Self {
        self.result_caps = ResultCaps {
            max_rows,
            max_bytes,
        };
        self
    }

    /// Attach the backend the generated SQL runs against.
    pub fn with_backend(mut self, backend: crate::backend::BackendConfig) -> Self {
        self.backend = Some(backend);
        self
    }

    /// Attach a shared idle pool (H-06).
    pub fn with_pool(mut self, pool: crate::gateway_pool::SharedBackendPool) -> Self {
        self.pool = Some(pool);
        self
    }

    /// Attach [`crate::gateway_cache::GatewayResultCache`] for query caching.
    #[cfg(feature = "query-cache")]
    pub fn with_result_cache(mut self, cache: crate::gateway_cache::GatewayResultCache) -> Self {
        self.set_result_cache(cache);
        self
    }

    /// Attach [`crate::gateway_cache::GatewayResultCache`] in place.
    #[cfg(feature = "query-cache")]
    pub fn set_result_cache(&mut self, cache: crate::gateway_cache::GatewayResultCache) {
        if self.config.caching.enabled {
            self.result_cache = Some(cache.with_max_ttl(self.config.caching.default_ttl));
        }
    }

    /// Whether generated `SELECT` statements use [`crate::gateway_cache::GatewayResultCache`].
    pub fn caches_results(&self) -> bool {
        #[cfg(feature = "query-cache")]
        {
            self.result_cache.is_some()
        }
        #[cfg(not(feature = "query-cache"))]
        {
            false
        }
    }

    /// Apply the gateway request policies to generated SQL.
    pub fn set_policy(&mut self, policy: crate::gateway_policy::SharedGatewayPolicy) {
        self.policy = Some(policy);
    }

    /// Preview the root SQL statement(s) `request` would execute (used by
    /// `[rate_limit] cost_estimation = true`).
    pub fn preview_sql(&self, request: &GraphQLRequest) -> Option<String> {
        let snapshot = self.snapshot.load_full();
        let raw = self.parse_cached(&request.query).ok()?;
        let doc = bind_document(
            &raw,
            request.operation_name.as_deref(),
            request.variables.as_ref(),
            true,
        )
        .ok()?;
        self.validate(&doc, &snapshot.schema).ok()?;
        match doc.operation_type {
            OperationType::Query => {
                let roots = self.plan_query_roots(&doc, &snapshot).ok()?;
                let mut sqls = Vec::new();
                for root in roots {
                    if let RootQueryKind::Table { plan, .. } = root.kind {
                        let (sql, _, _) = select_sql(&plan, None);
                        sqls.push(sql);
                    }
                }
                (!sqls.is_empty()).then(|| sqls.join("; "))
            }
            OperationType::Mutation if !self.read_only => {
                let muts = self.plan_mutations(&doc, &snapshot).ok()?;
                let sqls: Vec<String> = muts.into_iter().map(|m| m.sql).collect();
                (!sqls.is_empty()).then(|| sqls.join("; "))
            }
            _ => None,
        }
    }

    /// Execute a GraphQL request with default context.
    pub async fn execute(&self, request: GraphQLRequest) -> GraphQLResponse {
        self.execute_with_context(request, ExecutionContext::default())
            .await
    }

    /// Execute a GraphQL request with [`ExecutionContext`].
    pub async fn execute_with_context(
        &self,
        request: GraphQLRequest,
        context: ExecutionContext,
    ) -> GraphQLResponse {
        self.execute_gateway_request(request, context, None, None)
            .await
    }

    /// Execute a GraphQL request from the HTTP gateway with optional mapped
    /// backend credentials (`use_proxy_auth = true`) and peer IP.
    pub(crate) async fn execute_gateway_request(
        &self,
        request: GraphQLRequest,
        context: ExecutionContext,
        backend_auth: Option<(String, String)>,
        peer: Option<std::net::IpAddr>,
    ) -> GraphQLResponse {
        let start = Instant::now();
        let snapshot = self.snapshot.load_full();

        let raw = match self.parse_cached(&request.query) {
            Ok(r) => r,
            Err(e) => {
                self.metrics.record_error(&e);
                return GraphQLResponse::error(e);
            }
        };

        let document = match bind_document(
            &raw,
            request.operation_name.as_deref(),
            request.variables.as_ref(),
            true,
        ) {
            Ok(d) => d,
            Err(e) => {
                self.metrics.record_error(&e);
                return GraphQLResponse::error(e);
            }
        };

        if let Err(e) = self.validate(&document, &snapshot.schema) {
            self.metrics.record_error(&e);
            return GraphQLResponse::error(e);
        }

        // ALWAYS run authorize even when RawDocument came from ParsedDocCache!
        if let Err(e) = self.authorize(&document, &context) {
            self.metrics.record_error(&e);
            return GraphQLResponse::error(e);
        }

        let min_lsn = context
            .metadata
            .get(MIN_LSN_METADATA_KEY)
            .and_then(|s| s.parse::<u64>().ok());
        let env = ExecEnv {
            context: &context,
            backend_auth: backend_auth.as_ref(),
            peer,
            min_lsn,
        };

        let mut outcomes = Vec::new();
        let mut data = serde_json::Map::new();

        match document.operation_type {
            OperationType::Query => {
                let roots = match self.plan_query_roots(&document, &snapshot) {
                    Ok(r) => r,
                    Err(e) => {
                        self.metrics.record_error(&e);
                        return GraphQLResponse::error(e);
                    }
                };
                for root in &roots {
                    match &root.kind {
                        RootQueryKind::Typename => {
                            data.insert(
                                root.key.clone(),
                                serde_json::Value::String("Query".to_string()),
                            );
                        }
                        RootQueryKind::IntrospectSchema(sel) => {
                            match super::introspection::eval_schema(sel, &snapshot.schema) {
                                Ok(val) => {
                                    data.insert(root.key.clone(), val);
                                }
                                Err(e) => {
                                    self.metrics.record_error(&e);
                                    return GraphQLResponse::error(e);
                                }
                            }
                        }
                        RootQueryKind::IntrospectType(sel) => {
                            match super::introspection::eval_type(sel, &snapshot.schema) {
                                Ok(val) => {
                                    data.insert(root.key.clone(), val);
                                }
                                Err(e) => {
                                    self.metrics.record_error(&e);
                                    return GraphQLResponse::error(e);
                                }
                            }
                        }
                        RootQueryKind::Table { plan, singular } => {
                            match self
                                .resolve_table(plan, None, &snapshot, &env, &mut outcomes)
                                .await
                            {
                                Ok(rows) => {
                                    let shaped = if *singular {
                                        rows.into_iter()
                                            .next()
                                            .map(serde_json::Value::Object)
                                            .unwrap_or(serde_json::Value::Null)
                                    } else {
                                        serde_json::Value::Array(
                                            rows.into_iter()
                                                .map(serde_json::Value::Object)
                                                .collect(),
                                        )
                                    };
                                    data.insert(root.key.clone(), shaped);
                                }
                                Err(e) => {
                                    self.metrics.record_error(&e);
                                    let resp = GraphQLResponse::error(e);
                                    return self.with_cache_extension(resp, &outcomes);
                                }
                            }
                        }
                    }
                }
            }
            OperationType::Mutation => {
                if self.read_only || snapshot.schema.mutations.is_empty() {
                    let err = GraphQLError::validation_error(
                        "Mutations are disabled on this GraphQL gateway (read_only = true)",
                    );
                    self.metrics.record_error(&err);
                    return GraphQLResponse::error(err);
                }
                let mutations = match self.plan_mutations(&document, &snapshot) {
                    Ok(m) => m,
                    Err(e) => {
                        self.metrics.record_error(&e);
                        return GraphQLResponse::error(e);
                    }
                };
                for m in &mutations {
                    if m.is_typename {
                        data.insert(
                            m.key.clone(),
                            serde_json::Value::String("Mutation".to_string()),
                        );
                        continue;
                    }
                    match self
                        .execute_mutation(m, &snapshot, &env, &mut outcomes)
                        .await
                    {
                        Ok(val) => {
                            data.insert(m.key.clone(), val);
                        }
                        Err(e) => {
                            self.metrics.record_error(&e);
                            let resp = GraphQLResponse::error(e);
                            return self.with_cache_extension(resp, &outcomes);
                        }
                    }
                }
            }
            OperationType::Subscription => {
                let err = GraphQLError::validation_error(
                    "Subscription operations are not supported by the GraphQL gateway",
                );
                self.metrics.record_error(&err);
                return GraphQLResponse::error(err);
            }
        }

        let elapsed = start.elapsed();
        self.metrics.record_query(elapsed, document.operation_type);
        let response = GraphQLResponse::success(serde_json::Value::Object(data)).with_extension(
            "timing",
            serde_json::json!({
                "durationMs": elapsed.as_millis()
            }),
        );
        self.with_cache_extension(response, &outcomes)
    }

    fn with_cache_extension(
        &self,
        response: GraphQLResponse,
        outcomes: &[crate::gateway_cache::CacheOutcome],
    ) -> GraphQLResponse {
        if !self.caches_results() || outcomes.is_empty() {
            return response;
        }
        response.with_extension("cache", cache_extension(outcomes))
    }

    fn parse_cached(&self, query: &str) -> Result<Arc<RawDocument>, GraphQLError> {
        let caching = &self.config.caching;
        let use_cache = caching.cache_parsed_queries && caching.max_cached_queries > 0;
        if use_cache {
            if let Some(doc) = self.parsed_docs.lock().docs.get(query).cloned() {
                return Ok(doc);
            }
        }
        let doc = Arc::new(parse_raw_document(query)?);
        if use_cache {
            let mut guard = self.parsed_docs.lock();
            if !guard.docs.contains_key(query) {
                while guard.docs.len() >= caching.max_cached_queries {
                    match guard.order.pop_front() {
                        Some(oldest) => {
                            guard.docs.remove(&oldest);
                        }
                        None => break,
                    }
                }
                guard.order.push_back(query.to_string());
                guard.docs.insert(query.to_string(), doc.clone());
            }
        }
        Ok(doc)
    }

    /// Parse a GraphQL document without runtime variable substitution.
    pub fn parse(&self, query: &str) -> Result<ParsedDocument, GraphQLError> {
        let raw = parse_raw_document(query)?;
        bind_document(&raw, None, None, false)
    }

    /// Parse a single GraphQL value literal (`null`, `true`, `"str"`, `{a: [1, 2]}`).
    pub fn parse_value(&self, input: &str) -> Result<serde_json::Value, GraphQLError> {
        parse_standalone_value(input)?.to_unresolved_json()
    }

    fn validate(
        &self,
        document: &ParsedDocument,
        schema: &GraphQLSchema,
    ) -> Result<(), GraphQLError> {
        self.validator.validate(document, schema)
    }

    fn authorize(
        &self,
        _document: &ParsedDocument,
        _context: &ExecutionContext,
    ) -> Result<(), GraphQLError> {
        Ok(())
    }

    fn plan_query_roots(
        &self,
        document: &ParsedDocument,
        snapshot: &SchemaSnapshot,
    ) -> Result<Vec<RootQueryPlan>, GraphQLError> {
        let schema = &snapshot.schema;
        let mut out = Vec::with_capacity(document.selections.len());
        for selection in &document.selections {
            let key = selection.response_key().to_string();
            match selection.name.as_str() {
                "__typename" => {
                    out.push(RootQueryPlan {
                        key,
                        kind: RootQueryKind::Typename,
                    });
                    continue;
                }
                "__schema" => {
                    out.push(RootQueryPlan {
                        key,
                        kind: RootQueryKind::IntrospectSchema(selection.clone()),
                    });
                    continue;
                }
                "__type" => {
                    out.push(RootQueryPlan {
                        key,
                        kind: RootQueryKind::IntrospectType(selection.clone()),
                    });
                    continue;
                }
                _ => {}
            }

            // 1. Match explicit QueryDefinition (`order(id: ...)`, `orders(...)`, etc.)
            let matched_q = schema.queries.iter().find(|q| q.name == selection.name);
            let (type_name, singular, required_pk_arg) = if let Some(q) = matched_q {
                let req_arg = (!q.returns_list)
                    .then(|| {
                        q.arguments
                            .iter()
                            .find(|a| !a.nullable)
                            .map(|a| a.name.clone())
                    })
                    .flatten();
                (q.return_type.clone(), !q.returns_list, req_arg)
            } else if let Some(base) = selection.name.strip_suffix("ById") {
                // Support `<singular>ById(id: ...)` / `<tableCamel>ById(id: ...)`
                let found = schema.types.iter().find(|t| {
                    t.table_name.as_deref().is_some_and(|tbl| {
                        let u = unqualified(tbl);
                        let (sing, plur) = root_query_names(u);
                        sing == base || plur == base || to_camel_case(u) == base
                    })
                });
                let Some(t) = found else {
                    return Err(GraphQLError::validation_error(format!(
                        "Cannot query field '{}' on type 'Query'",
                        selection.name
                    )));
                };
                let pk_arg = snapshot
                    .tables
                    .get(&t.name)
                    .and_then(|info| info.primary_key.first())
                    .map(|c| to_camel_case(c))
                    .unwrap_or_else(|| "id".to_string());
                (t.name.clone(), true, Some(pk_arg))
            } else {
                // Direct snake_case / camelCase table fallback
                let table = to_snake_case(&selection.name);
                let found = schema.types.iter().find(|t| {
                    t.table_name
                        .as_deref()
                        .is_some_and(|name| unqualified(name) == table)
                });
                let Some(t) = found else {
                    return Err(GraphQLError::validation_error(format!(
                        "Cannot query field '{}' on type 'Query'",
                        selection.name
                    )));
                };
                (t.name.clone(), false, None)
            };

            if let Some(req_pk) = required_pk_arg {
                let present = selection
                    .arguments
                    .get(&req_pk)
                    .or_else(|| selection.arguments.get("id"))
                    .is_some_and(|v| !v.is_null());
                if !present {
                    return Err(GraphQLError::validation_error(format!(
                        "Field '{}' argument '{}' of type 'ID!' is required, but it was not provided",
                        selection.name, req_pk
                    )));
                }
            }

            let mut table_plan = self.plan_table(selection, &type_name, snapshot, 0)?;
            if singular {
                table_plan.limit = Some(1);
            }
            out.push(RootQueryPlan {
                key,
                kind: RootQueryKind::Table {
                    plan: table_plan,
                    singular,
                },
            });
        }
        Ok(out)
    }

    fn plan_mutations(
        &self,
        document: &ParsedDocument,
        snapshot: &SchemaSnapshot,
    ) -> Result<Vec<MutationPlan>, GraphQLError> {
        let schema = &snapshot.schema;
        let mut out = Vec::with_capacity(document.selections.len());
        for selection in &document.selections {
            let key = selection.response_key().to_string();
            if selection.name == "__typename" {
                out.push(MutationPlan {
                    key,
                    is_typename: true,
                    non_null: true,
                    sql: String::new(),
                    params: Vec::new(),
                    columns: Vec::new(),
                    table: empty_table_plan(),
                });
                continue;
            }

            // Match exact `createOrders` or singular `createOrder`
            let mut_def = schema
                .mutations
                .iter()
                .find(|m| m.name == selection.name)
                .or_else(|| {
                    schema.mutations.iter().find(|m| {
                        let Some(tbl) = m.table_name.as_deref() else {
                            return false;
                        };
                        let (sing, _) = root_query_names(unqualified(tbl));
                        let sing_pascal = to_pascal_case(&sing);
                        let alt = match m.kind {
                            MutationKind::Create => format!("create{sing_pascal}"),
                            MutationKind::Update => format!("update{sing_pascal}"),
                            MutationKind::Delete => format!("delete{sing_pascal}"),
                        };
                        alt == selection.name
                    })
                })
                .ok_or_else(|| {
                    GraphQLError::validation_error(format!(
                        "Cannot query field '{}' on type 'Mutation'",
                        selection.name
                    ))
                })?;

            let type_name = &mut_def.return_type;
            let info = snapshot.tables.get(type_name).ok_or_else(|| {
                GraphQLError::validation_error(format!("Type '{type_name}' maps to no SQL table"))
            })?;
            let table_plan = self.plan_table_projection(selection, type_name, snapshot, 0)?;
            let returning_cols = returning_columns(&table_plan);
            let returning_sql = format_returning(&returning_cols);
            let tbl_ident = table_identifier(&info.sql_name);

            let (sql, params) = match mut_def.kind {
                MutationKind::Create => {
                    let input_obj = selection
                        .arguments
                        .get("input")
                        .and_then(|v| v.as_object())
                        .ok_or_else(|| {
                            GraphQLError::validation_error(format!(
                                "Mutation '{}' requires an 'input' object argument",
                                selection.name
                            ))
                        })?;
                    for rule in &info.columns {
                        if !rule.nullable
                            && !rule.has_default
                            && !rule.is_auto_pk
                            && !input_obj.contains_key(&rule.graphql_name)
                            && !input_obj.contains_key(&rule.sql_name)
                        {
                            return Err(GraphQLError::validation_error(format!(
                                "Missing required field '{}' in Create{}Input",
                                rule.graphql_name, type_name
                            )));
                        }
                    }
                    let mut col_idents = Vec::new();
                    let mut placeholders = Vec::new();
                    let mut params = Vec::new();
                    for (k, v) in input_obj {
                        let rule = info
                            .columns
                            .iter()
                            .find(|c| c.graphql_name == *k || c.sql_name == *k)
                            .ok_or_else(|| {
                                GraphQLError::validation_error(format!(
                                    "Unknown input field '{k}' on Create{type_name}Input"
                                ))
                            })?;
                        col_idents.push(quote_identifier(&rule.sql_name));
                        params.push(scalar_param_of(v, Some(&rule.scalar)));
                        placeholders.push(format!("${}", params.len()));
                    }
                    let sql = if col_idents.is_empty() {
                        format!("INSERT INTO {tbl_ident} DEFAULT VALUES RETURNING {returning_sql}")
                    } else {
                        format!(
                            "INSERT INTO {tbl_ident} ({}) VALUES ({}) RETURNING {returning_sql}",
                            col_idents.join(", "),
                            placeholders.join(", ")
                        )
                    };
                    (sql, params)
                }
                MutationKind::Update => {
                    let (pk_col, pk_scalar, pk_val) = extract_pk_arg(selection, info, type_name)?;
                    let input_obj = selection
                        .arguments
                        .get("input")
                        .and_then(|v| v.as_object())
                        .ok_or_else(|| {
                            GraphQLError::validation_error(format!(
                                "Mutation '{}' requires an 'input' object argument",
                                selection.name
                            ))
                        })?;
                    if input_obj.is_empty() {
                        return Err(GraphQLError::validation_error(format!(
                            "Mutation '{}' requires at least one field in 'input'",
                            selection.name
                        )));
                    }
                    let mut sets = Vec::new();
                    let mut params = Vec::new();
                    for (k, v) in input_obj {
                        let rule = info
                            .columns
                            .iter()
                            .find(|c| c.graphql_name == *k || c.sql_name == *k)
                            .ok_or_else(|| {
                                GraphQLError::validation_error(format!(
                                    "Unknown input field '{k}' on Update{type_name}Input"
                                ))
                            })?;
                        params.push(scalar_param_of(v, Some(&rule.scalar)));
                        sets.push(format!(
                            "{} = ${}",
                            quote_identifier(&rule.sql_name),
                            params.len()
                        ));
                    }
                    params.push(scalar_param_of(pk_val, pk_scalar));
                    let pk_idx = params.len();
                    let sql = format!(
                        "UPDATE {tbl_ident} SET {} WHERE {} = ${pk_idx} RETURNING {returning_sql}",
                        sets.join(", "),
                        quote_identifier(&pk_col)
                    );
                    (sql, params)
                }
                MutationKind::Delete => {
                    let (pk_col, pk_scalar, pk_val) = extract_pk_arg(selection, info, type_name)?;
                    let params = vec![scalar_param_of(pk_val, pk_scalar)];
                    let sql = format!(
                        "DELETE FROM {tbl_ident} WHERE {} = $1 RETURNING {returning_sql}",
                        quote_identifier(&pk_col)
                    );
                    (sql, params)
                }
            };

            out.push(MutationPlan {
                key,
                is_typename: false,
                non_null: mut_def.non_null,
                sql,
                params,
                columns: returning_cols,
                table: table_plan,
            });
        }
        Ok(out)
    }

    fn plan_table_projection(
        &self,
        selection: &ParsedSelection,
        type_name: &str,
        snapshot: &SchemaSnapshot,
        depth: u32,
    ) -> Result<TablePlan, GraphQLError> {
        let schema = &snapshot.schema;
        let type_def = schema
            .get_type(type_name)
            .ok_or_else(|| GraphQLError::validation_error(format!("Unknown type '{type_name}'")))?;
        let info = snapshot.tables.get(type_name).ok_or_else(|| {
            GraphQLError::validation_error(format!("Type '{type_name}' reads no table"))
        })?;
        if selection.selections.is_empty() {
            return Err(GraphQLError::validation_error(format!(
                "Field '{}' of type '{type_name}' must have a selection of subfields",
                selection.name
            )));
        }
        let mut plan = TablePlan {
            type_name: type_name.to_string(),
            sql_name: info.sql_name.clone(),
            outputs: Vec::new(),
            where_expr: None,
            limit: None,
            offset: None,
            relations: Vec::new(),
        };
        for field in &selection.selections {
            if field.name == "__typename" {
                plan.outputs.push(OutputField {
                    key: field.response_key().to_string(),
                    column: None,
                });
                continue;
            }
            if field.selections.is_empty() {
                let def = type_def.get_field(&field.name).ok_or_else(|| {
                    GraphQLError::validation_error(format!(
                        "Cannot query field '{}' on type '{type_name}'",
                        field.name
                    ))
                })?;
                if !matches!(&def.graphql_type, FieldType::Scalar(_)) {
                    return Err(GraphQLError::validation_error(format!(
                        "Field '{}' of type '{type_name}' is not a scalar",
                        field.name
                    )));
                }
                plan.outputs.push(OutputField {
                    key: field.response_key().to_string(),
                    column: Some(def.column_name.clone().unwrap_or_else(|| def.name.clone())),
                });
                continue;
            }
            let relation = schema
                .get_relationships_for(type_name)
                .into_iter()
                .find(|r| r.field_name == field.name)
                .ok_or_else(|| {
                    GraphQLError::validation_error(format!(
                        "Cannot query field '{}' on type '{type_name}'",
                        field.name
                    ))
                })?;
            if depth + 1 > self.config.limits.max_depth {
                return Err(GraphQLError::new(
                    format!(
                        "Query depth exceeds maximum allowed {}",
                        self.config.limits.max_depth
                    ),
                    ErrorCode::QueryTooComplex,
                ));
            }
            let child = self.plan_table(field, &relation.to_type, snapshot, depth + 1)?;
            plan.relations.push(RelationPlan {
                key: field.response_key().to_string(),
                parent_column: relation.from_column.clone(),
                child_column: relation.to_column.clone(),
                many: relation.relation_type.is_list(),
                limit: field
                    .arguments
                    .get("limit")
                    .and_then(|v| v.as_u64())
                    .map(|v| v as usize),
                offset: field
                    .arguments
                    .get("offset")
                    .and_then(|v| v.as_u64())
                    .map(|v| v as usize),
                child,
            });
        }
        Ok(plan)
    }

    fn plan_table(
        &self,
        selection: &ParsedSelection,
        type_name: &str,
        snapshot: &SchemaSnapshot,
        depth: u32,
    ) -> Result<TablePlan, GraphQLError> {
        let mut plan = self.plan_table_projection(selection, type_name, snapshot, depth)?;
        let type_def = snapshot
            .schema
            .get_type(type_name)
            .ok_or_else(|| GraphQLError::validation_error(format!("Unknown type '{type_name}'")))?;
        let info = snapshot.tables.get(type_name).ok_or_else(|| {
            GraphQLError::validation_error(format!("Type '{type_name}' reads no table"))
        })?;

        let mut exprs = Vec::new();

        // PK lookup argument (`id` or `<pkCamel>`)
        let pk_col_opt = info.primary_key.first().cloned();
        let pk_camel = pk_col_opt.as_deref().map(to_camel_case);
        let pk_arg_val = pk_camel
            .as_deref()
            .and_then(|k| selection.arguments.get(k))
            .or_else(|| selection.arguments.get("id"));
        if let Some(id_val) = pk_arg_val {
            let column = pk_col_opt.ok_or_else(|| {
                GraphQLError::validation_error(format!(
                    "Type '{type_name}' has no primary key to look up by id"
                ))
            })?;
            let scalar = info.column_types.get(&column).cloned();
            exprs.push(FilterExpr::Leaf(PlannedFilter {
                column,
                scalar,
                operator: FilterOperator::Eq,
                value: id_val.clone(),
            }));
        }

        if let Some(where_val) = selection.arguments.get("where") {
            if !where_val.is_null() {
                if let Some(parsed) = parse_where_expr(where_val, type_def, info, type_name, 0)? {
                    exprs.push(parsed);
                }
            }
        }

        plan.where_expr = match exprs.len() {
            0 => None,
            1 => exprs.into_iter().next(),
            _ => Some(FilterExpr::And(exprs)),
        };

        if depth == 0 {
            plan.limit = selection.arguments.get("limit").and_then(|v| v.as_u64());
            plan.offset = selection.arguments.get("offset").and_then(|v| v.as_u64());
        }
        Ok(plan)
    }

    fn resolve_table<'a>(
        &'a self,
        plan: &'a TablePlan,
        restrict: Option<(&'a str, &'a [ParamValue])>,
        snapshot: &'a SchemaSnapshot,
        env: &'a ExecEnv<'a>,
        outcomes: &'a mut Vec<crate::gateway_cache::CacheOutcome>,
    ) -> TableRowsFuture<'a> {
        Box::pin(async move {
            let (sql, params, columns) = select_sql(plan, restrict);
            let rows = self
                .run_statement(
                    StatementSpec {
                        sql: &sql,
                        params: &params,
                        columns: &columns,
                        type_name: &plan.type_name,
                        force_write: false,
                        allow_cache: true,
                    },
                    snapshot,
                    env,
                    outcomes,
                )
                .await?;
            self.attach_children(
                plan,
                rows,
                restrict.map(|(c, _)| c),
                snapshot,
                env,
                outcomes,
            )
            .await
        })
    }

    async fn attach_children<'a>(
        &'a self,
        plan: &'a TablePlan,
        rows: Vec<serde_json::Map<String, serde_json::Value>>,
        group_by: Option<&'a str>,
        snapshot: &'a SchemaSnapshot,
        env: &'a ExecEnv<'a>,
        outcomes: &'a mut Vec<crate::gateway_cache::CacheOutcome>,
    ) -> Result<Vec<serde_json::Map<String, serde_json::Value>>, GraphQLError> {
        let mut children = Vec::with_capacity(plan.relations.len());
        for relation in &plan.relations {
            let child_scalar = snapshot
                .tables
                .get(&relation.child.type_name)
                .and_then(|t| t.column_types.get(&relation.child_column));
            let mut seen_keys = std::collections::BTreeSet::new();
            let mut bound_keys = Vec::new();
            for row in &rows {
                if let Some(val) = row.get(&relation.parent_column) {
                    if let Some(txt) = key_text(val) {
                        if seen_keys.insert(txt) {
                            bound_keys.push(scalar_param_of(val, child_scalar));
                        }
                    }
                }
            }
            let found = if bound_keys.is_empty() {
                Vec::new()
            } else {
                self.resolve_table(
                    &relation.child,
                    Some((&relation.child_column, &bound_keys)),
                    snapshot,
                    env,
                    outcomes,
                )
                .await?
            };
            let mut grouped: HashMap<String, Vec<serde_json::Map<String, serde_json::Value>>> =
                HashMap::new();
            for mut child in found {
                let key = child
                    .remove(&hidden(&relation.child_column))
                    .as_ref()
                    .and_then(key_text);
                if let Some(key) = key {
                    grouped.entry(key).or_default().push(child);
                }
            }
            children.push(grouped);
        }
        Ok(rows
            .into_iter()
            .map(|row| shape_row(plan, row, &children, group_by))
            .collect())
    }

    async fn execute_mutation(
        &self,
        mutation: &MutationPlan,
        snapshot: &SchemaSnapshot,
        env: &ExecEnv<'_>,
        outcomes: &mut Vec<crate::gateway_cache::CacheOutcome>,
    ) -> Result<serde_json::Value, GraphQLError> {
        let rows = self
            .run_statement(
                StatementSpec {
                    sql: &mutation.sql,
                    params: &mutation.params,
                    columns: &mutation.columns,
                    type_name: &mutation.table.type_name,
                    force_write: true,
                    allow_cache: false,
                },
                snapshot,
                env,
                outcomes,
            )
            .await?;
        let shaped = self
            .attach_children(&mutation.table, rows, None, snapshot, env, outcomes)
            .await?;
        match shaped.into_iter().next() {
            Some(obj) => Ok(serde_json::Value::Object(obj)),
            None if mutation.non_null => Err(GraphQLError::internal(
                "Mutation returned no row for non-null return type",
            )),
            None => Ok(serde_json::Value::Null),
        }
    }

    async fn run_statement(
        &self,
        spec: StatementSpec<'_>,
        snapshot: &SchemaSnapshot,
        env: &ExecEnv<'_>,
        outcomes: &mut Vec<crate::gateway_cache::CacheOutcome>,
    ) -> Result<Vec<serde_json::Map<String, serde_json::Value>>, GraphQLError> {
        let Some(mut bcfg) = self.backend.clone() else {
            return Err(GraphQLError::internal(NO_BACKEND_ERROR));
        };
        if let Some((role, password)) = env.backend_auth {
            bcfg.user = role.clone();
            bcfg.password = Some(password.clone());
        }
        if let Some(p) = &self.policy {
            if bcfg.tls_mode == crate::backend::TlsMode::Disable {
                let (mode, tls_cfg) = p.backend_tls();
                bcfg.tls_mode = mode;
                bcfg.tls_config = tls_cfg;
            }
        }
        let analytics_user = env.context.user_id.as_deref().unwrap_or(&bcfg.user);
        let node = format!("{}:{}", bcfg.host, bcfg.port);

        if let Some(p) = &self.policy {
            p.await_switchover(spec.sql, spec.force_write, bcfg.query_timeout)
                .await
                .map_err(|denied| GraphQLError::internal(denied.to_string()))?;
        }
        let _node_admission = match &self.policy {
            Some(p) => Some(
                p.check_node(&node)
                    .map_err(|denied| GraphQLError::internal(denied.to_string()))?,
            ),
            None => None,
        };
        let tenant = env
            .context
            .metadata
            .get(crate::gateway_policy::TENANT_METADATA_KEY)
            .map(|t| crate::gateway_policy::GatewayTenant(t.clone()));
        let (sql, _rate_guard): (
            std::borrow::Cow<'_, str>,
            crate::gateway_policy::GatewayGuard,
        ) = match &self.policy {
            Some(p) => {
                let who = crate::gateway_policy::RequestIdentity {
                    peer: env.peer,
                    user: analytics_user,
                    database: bcfg.database.as_deref(),
                    tenant: tenant.as_ref(),
                    sql: Some(spec.sql),
                };
                let admitted = crate::server::admission::admit_gateway_statement(
                    crate::server::admission::AdmissionEntryPoint::Graphql,
                    spec.sql,
                    p,
                    who,
                    crate::server::admission::RateLimitMode::Check,
                )
                .await
                .map_err(|refusal| {
                    let code = match refusal.kind {
                        #[cfg(feature = "rate-limiting")]
                        crate::server::admission::AdmissionRefusalKind::RateLimited => {
                            crate::graphql::ErrorCode::RateLimited
                        }
                        #[cfg(feature = "wasm-plugins")]
                        crate::server::admission::AdmissionRefusalKind::PluginBlocked => {
                            crate::graphql::ErrorCode::Forbidden
                        }
                        #[cfg(feature = "multi-tenancy")]
                        crate::server::admission::AdmissionRefusalKind::TenantRefused => {
                            crate::graphql::ErrorCode::Forbidden
                        }
                        #[cfg(feature = "rate-limiting")]
                        crate::server::admission::AdmissionRefusalKind::Cancelled => {
                            crate::graphql::ErrorCode::Timeout
                        }
                    };
                    GraphQLError::new(refusal.message, code)
                })?;
                (admitted.sql, admitted.rate_guard)
            }
            None => (
                std::borrow::Cow::Borrowed(spec.sql),
                crate::gateway_policy::GatewayGuard::default(),
            ),
        };

        // Deterministic column typing from SchemaSnapshot's full table column map!
        let table_column_types = snapshot.tables.get(spec.type_name).map(|t| &t.column_types);

        #[cfg(feature = "query-cache")]
        let mut ticket = match self.result_cache.as_ref().filter(|_| spec.allow_cache) {
            Some(cache) => {
                use crate::gateway_cache::{record, CacheOutcome, GatewayKey, GatewayLookup};
                use crate::gateway_policy::GatewayKind;
                if env.min_lsn.is_some() {
                    record(GatewayKind::Graphql, CacheOutcome::Bypass);
                    outcomes.push(CacheOutcome::Bypass);
                    None
                } else {
                    let generation = snapshot.generation.to_be_bytes();
                    let principal = env.context.user_id.as_deref().or(Some(bcfg.user.as_str()));
                    let key = GatewayKey {
                        principal,
                        tenant: tenant.as_ref().map(|t| t.0.as_str()),
                        params: spec.params,
                        shape: &generation,
                    };
                    let type_ttl = self
                        .config
                        .caching
                        .type_ttls
                        .get(spec.type_name)
                        .copied()
                        .filter(|ttl| *ttl < self.config.caching.default_ttl);
                    let lookup = match type_ttl {
                        Some(ttl) => cache.lookup_capped(&sql, &key, ttl).await,
                        None => cache.lookup(&sql, &key).await,
                    };
                    match lookup {
                        GatewayLookup::Hit { data, .. } => {
                            if let Ok(rows) = serde_json::from_slice(&data) {
                                outcomes.push(CacheOutcome::Hit);
                                return Ok(rows);
                            }
                            outcomes.push(CacheOutcome::Bypass);
                            None
                        }
                        GatewayLookup::Miss(t) => {
                            outcomes.push(CacheOutcome::Miss);
                            Some(t)
                        }
                        GatewayLookup::Bypass(_) => {
                            outcomes.push(CacheOutcome::Bypass);
                            None
                        }
                    }
                }
            }
            None => None,
        };
        #[cfg(not(feature = "query-cache"))]
        let _ = &outcomes;

        let connected = match self.pool.as_ref() {
            Some(pool) => pool.acquire(&bcfg).await,
            None => crate::backend::BackendClient::connect(&bcfg).await,
        };
        let mut client = match connected {
            Ok(c) => c,
            Err(e) => {
                #[cfg(feature = "query-cache")]
                let _ = ticket.take();
                if let Some(p) = &self.policy {
                    p.record(&node, false, &e.to_string());
                }
                return Err(GraphQLError::internal(format!("backend connect: {}", e)));
            }
        };
        #[cfg(feature = "query-cache")]
        if client
            .server_parameters
            .get("server_version")
            .is_some_and(|version| version.contains("HeliosDB"))
        {
            if let Some(cache) = self.result_cache.as_ref() {
                cache.note_heliosdb_backend();
            }
        }
        #[cfg(feature = "query-cache")]
        if let (Some(cache), Some(t)) = (self.result_cache.as_ref(), ticket.as_mut()) {
            cache.resolve_miss_dependencies(&mut client, t).await;
        }

        let started = self
            .policy
            .as_ref()
            .is_some_and(|p| p.has_analytics())
            .then(Instant::now);
        let mirror_flip_epoch = spec
            .force_write
            .then(|| self.policy.as_ref().and_then(|p| p.mirror_flip_epoch()))
            .flatten();
        let res = if spec.params.is_empty() {
            client
                .simple_query_bounded(&sql, self.result_caps.max_rows, self.result_caps.max_bytes)
                .await
        } else {
            client
                .query_with_params_bounded(
                    &sql,
                    spec.params,
                    self.result_caps.max_rows,
                    self.result_caps.max_bytes,
                )
                .await
        };
        if let Some(p) = &self.policy {
            p.note_statement(&sql, crate::gateway_policy::GatewayKind::Graphql)
                .await;
        }
        let bounded = match res {
            Ok(b) => {
                if let Some(p) = &self.policy {
                    p.record(&node, true, "");
                    if spec.force_write {
                        p.offer_gateway_param_write(&sql, spec.params, mirror_flip_epoch);
                    }
                    if let Some(started) = started {
                        p.record_analytics(crate::gateway_policy::GatewayAnalyticsSample {
                            sql: &sql,
                            node: &node,
                            user: analytics_user,
                            database: bcfg.database.as_deref().unwrap_or(""),
                            peer: env.peer,
                            duration: started.elapsed(),
                            rows: b.result.rows.len() as u64,
                            error: None,
                        });
                    }
                }
                b
            }
            Err(e) => {
                let sqlstate = client.last_error_sqlstate().map(str::to_string);
                if let Some(p) = &self.policy {
                    let backend_fault = matches!(&e, crate::backend::BackendError::Closed)
                        || matches!(
                            &e,
                            crate::backend::BackendError::Io(io_err)
                                if io_err.kind() != std::io::ErrorKind::TimedOut
                        );
                    if backend_fault {
                        p.record(&node, false, &e.to_string());
                    } else {
                        p.record(&node, true, sqlstate.as_deref().unwrap_or(""));
                    }
                    if let Some(started) = started {
                        let err_text = sqlstate.unwrap_or_else(|| e.to_string());
                        p.record_analytics(crate::gateway_policy::GatewayAnalyticsSample {
                            sql: &sql,
                            node: &node,
                            user: analytics_user,
                            database: bcfg.database.as_deref().unwrap_or(""),
                            peer: env.peer,
                            duration: started.elapsed(),
                            rows: 0,
                            error: Some(&err_text),
                        });
                    }
                }
                if let Some(pool) = self.pool.as_ref() {
                    pool.discard(client);
                }
                return Err(GraphQLError::internal(format!("backend query: {}", e)));
            }
        };

        let refused = bounded.truncation.is_truncated().then(|| {
            crate::gateway_policy::note_result_refused(
                crate::gateway_policy::ResultGateway::Graphql,
            );
            GraphQLError::new(
                crate::gateway_policy::result_cap_message(
                    "graphql_gateway",
                    bounded.truncation,
                    self.result_caps.max_rows,
                    self.result_caps.max_bytes,
                ),
                ErrorCode::ResultTooLarge,
            )
        });
        if let Some(pool) = self.pool.as_ref() {
            if crate::gateway_pool::statement_is_session_neutral(&sql) {
                pool.release(&bcfg, client);
            } else {
                pool.discard(client);
            }
        }
        if let Some(err) = refused {
            return Err(err);
        }

        let qr = bounded.result;
        let names: Vec<&str> = if qr.columns.len() == spec.columns.len() && !qr.columns.is_empty() {
            qr.columns.iter().map(|c| c.name.as_str()).collect()
        } else if !spec.columns.is_empty() {
            spec.columns.iter().map(String::as_str).collect()
        } else {
            qr.columns.iter().map(|c| c.name.as_str()).collect()
        };

        let rows: Vec<serde_json::Map<String, serde_json::Value>> = qr
            .rows
            .iter()
            .map(|row| {
                names
                    .iter()
                    .zip(row)
                    .map(|(name, cell)| {
                        let scalar = table_column_types
                            .and_then(|m| m.get(*name))
                            .unwrap_or(&GraphQLScalar::String);
                        (name.to_string(), cell_to_json(cell, scalar))
                    })
                    .collect()
            })
            .collect();

        #[cfg(feature = "query-cache")]
        if let (Some(cache), Some(t)) = (self.result_cache.as_ref(), ticket) {
            if let Ok(data) = serde_json::to_vec(&rows) {
                cache
                    .store(&sql, t, bytes::Bytes::from(data), rows.len())
                    .await;
            }
        }

        Ok(rows)
    }

    /// Run `sql` through the engine's statement path (tests).
    #[cfg(test)]
    pub(crate) async fn execute_sql_for_test(&self, sql: &str) -> Result<(), GraphQLError> {
        let snapshot = self.snapshot.load_full();
        let ctx = ExecutionContext::default();
        let env = ExecEnv {
            context: &ctx,
            backend_auth: None,
            peer: None,
            min_lsn: None,
        };
        self.run_statement(
            StatementSpec {
                sql,
                params: &[],
                columns: &[],
                type_name: "",
                force_write: false,
                allow_cache: false,
            },
            &snapshot,
            &env,
            &mut Vec::new(),
        )
        .await
        .map(|_| ())
    }

    /// Initial schema reference (SemVer-compatible with `v3.1.0`).
    pub fn schema(&self) -> &GraphQLSchema {
        &self.initial_schema
    }

    /// Live atomically swapped schema.
    pub fn current_schema(&self) -> Arc<GraphQLSchema> {
        self.snapshot.load().schema.clone()
    }

    /// Engine configuration.
    pub fn config(&self) -> &GraphQLConfig {
        &self.config
    }

    /// Engine metrics.
    pub fn metrics(&self) -> &GraphQLMetrics {
        &self.metrics
    }

    /// Generate SDL from the live schema snapshot.
    pub fn generate_sdl(&self) -> String {
        self.snapshot.load().schema.to_sdl()
    }
}

struct ExecEnv<'a> {
    context: &'a ExecutionContext,
    backend_auth: Option<&'a (String, String)>,
    peer: Option<std::net::IpAddr>,
    min_lsn: Option<u64>,
}

struct StatementSpec<'a> {
    sql: &'a str,
    params: &'a [ParamValue],
    columns: &'a [String],
    type_name: &'a str,
    force_write: bool,
    allow_cache: bool,
}

#[derive(Debug, Clone)]
struct RootQueryPlan {
    key: String,
    kind: RootQueryKind,
}

#[derive(Debug, Clone)]
enum RootQueryKind {
    Typename,
    IntrospectSchema(ParsedSelection),
    IntrospectType(ParsedSelection),
    Table { plan: TablePlan, singular: bool },
}

#[derive(Debug, Clone)]
struct MutationPlan {
    key: String,
    is_typename: bool,
    non_null: bool,
    sql: String,
    params: Vec<ParamValue>,
    columns: Vec<String>,
    table: TablePlan,
}

#[derive(Debug, Clone)]
struct TablePlan {
    type_name: String,
    sql_name: String,
    outputs: Vec<OutputField>,
    where_expr: Option<FilterExpr>,
    limit: Option<u64>,
    offset: Option<u64>,
    relations: Vec<RelationPlan>,
}

fn empty_table_plan() -> TablePlan {
    TablePlan {
        type_name: String::new(),
        sql_name: String::new(),
        outputs: Vec::new(),
        where_expr: None,
        limit: None,
        offset: None,
        relations: Vec::new(),
    }
}

#[derive(Debug, Clone)]
struct OutputField {
    key: String,
    column: Option<String>,
}

#[derive(Debug, Clone)]
enum FilterExpr {
    Leaf(PlannedFilter),
    And(Vec<FilterExpr>),
    Or(Vec<FilterExpr>),
}

#[derive(Debug, Clone)]
struct PlannedFilter {
    column: String,
    scalar: Option<GraphQLScalar>,
    operator: FilterOperator,
    value: serde_json::Value,
}

#[derive(Debug, Clone)]
struct RelationPlan {
    key: String,
    parent_column: String,
    child_column: String,
    many: bool,
    limit: Option<usize>,
    offset: Option<usize>,
    child: TablePlan,
}

fn parse_where_expr(
    val: &serde_json::Value,
    type_def: &super::introspector::GraphQLType,
    info: &TableInfo,
    type_name: &str,
    depth: usize,
) -> Result<Option<FilterExpr>, GraphQLError> {
    if depth > 16 {
        return Err(GraphQLError::new(
            "Filter nesting exceeds maximum depth",
            ErrorCode::QueryTooComplex,
        ));
    }
    let Some(obj) = val.as_object() else {
        return Err(GraphQLError::validation_error(format!(
            "'where' argument on '{type_name}' must be an input object"
        )));
    };
    let mut parts = Vec::new();
    for (field, cond) in obj {
        if field == "AND" || field == "OR" {
            let Some(arr) = cond.as_array() else {
                return Err(GraphQLError::validation_error(format!(
                    "'{field}' filter on '{type_name}' must be a list of filter objects"
                )));
            };
            let mut sub = Vec::new();
            for item in arr {
                if let Some(e) = parse_where_expr(item, type_def, info, type_name, depth + 1)? {
                    sub.push(e);
                }
            }
            if !sub.is_empty() {
                parts.push(if field == "AND" {
                    FilterExpr::And(sub)
                } else {
                    FilterExpr::Or(sub)
                });
            }
            continue;
        }
        let def = type_def.get_field(field).ok_or_else(|| {
            GraphQLError::validation_error(format!(
                "Cannot filter on field '{field}' of type '{type_name}'"
            ))
        })?;
        let column = def.column_name.clone().unwrap_or_else(|| def.name.clone());
        let scalar = info.column_types.get(&column).cloned();
        let Some(ops) = cond.as_object() else {
            return Err(GraphQLError::validation_error(format!(
                "The filter on '{field}' must be an object of operators"
            )));
        };
        for (op, value) in ops {
            let operator = filter_operator(op).ok_or_else(|| {
                GraphQLError::validation_error(format!("Unknown filter operator '{op}'"))
            })?;
            parts.push(FilterExpr::Leaf(PlannedFilter {
                column: column.clone(),
                scalar: scalar.clone(),
                operator,
                value: value.clone(),
            }));
        }
    }
    Ok(match parts.len() {
        0 => None,
        1 => parts.into_iter().next(),
        _ => Some(FilterExpr::And(parts)),
    })
}

fn extract_pk_arg<'a>(
    selection: &'a ParsedSelection,
    info: &'a TableInfo,
    type_name: &str,
) -> Result<(String, Option<&'a GraphQLScalar>, &'a serde_json::Value), GraphQLError> {
    let pk_col = info.primary_key.first().cloned().ok_or_else(|| {
        GraphQLError::validation_error(format!("Type '{type_name}' has no primary key"))
    })?;
    let pk_camel = to_camel_case(&pk_col);
    let pk_val = selection
        .arguments
        .get(&pk_camel)
        .or_else(|| selection.arguments.get("id"))
        .filter(|v| !v.is_null())
        .ok_or_else(|| {
            GraphQLError::validation_error(format!(
                "Mutation '{}' requires primary key argument '{pk_camel}'",
                selection.name
            ))
        })?;
    let scalar = info.column_types.get(&pk_col);
    Ok((pk_col, scalar, pk_val))
}

fn returning_columns(plan: &TablePlan) -> Vec<String> {
    let mut columns = Vec::new();
    let mut add = |c: &str| {
        if !columns.iter().any(|x| x == c) {
            columns.push(c.to_string());
        }
    };
    for output in &plan.outputs {
        if let Some(c) = &output.column {
            add(c);
        }
    }
    for rel in &plan.relations {
        add(&rel.parent_column);
    }
    if columns.is_empty() {
        columns.push(String::new());
    }
    columns
}

fn format_returning(columns: &[String]) -> String {
    columns
        .iter()
        .map(|c| {
            if c.is_empty() {
                "1".to_string()
            } else {
                quote_identifier(c)
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn unqualified(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name).trim()
}

fn hidden(column: &str) -> String {
    format!("\u{0}{column}")
}

fn key_text(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Bool(b) => Some(b.to_string()),
        serde_json::Value::Number(n) => Some(n.to_string()),
        other => Some(other.to_string()),
    }
}

fn quote_identifier(name: &str) -> String {
    name.split('.')
        .map(|part| format!("\"{}\"", part.trim().replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(".")
}

const RESERVED_WORDS: &[&str] = &[
    "all",
    "analyse",
    "analyze",
    "and",
    "any",
    "array",
    "as",
    "asc",
    "asymmetric",
    "authorization",
    "binary",
    "both",
    "case",
    "cast",
    "check",
    "collate",
    "collation",
    "column",
    "concurrently",
    "constraint",
    "create",
    "cross",
    "current_catalog",
    "current_date",
    "current_role",
    "current_schema",
    "current_time",
    "current_timestamp",
    "current_user",
    "default",
    "deferrable",
    "desc",
    "distinct",
    "do",
    "else",
    "end",
    "except",
    "false",
    "fetch",
    "for",
    "foreign",
    "freeze",
    "from",
    "full",
    "grant",
    "group",
    "having",
    "ilike",
    "in",
    "initially",
    "inner",
    "intersect",
    "into",
    "is",
    "isnull",
    "join",
    "lateral",
    "leading",
    "left",
    "like",
    "limit",
    "localtime",
    "localtimestamp",
    "natural",
    "not",
    "notnull",
    "null",
    "offset",
    "on",
    "only",
    "or",
    "order",
    "outer",
    "overlaps",
    "placing",
    "primary",
    "references",
    "returning",
    "right",
    "select",
    "session_user",
    "similar",
    "some",
    "symmetric",
    "system_user",
    "table",
    "tablesample",
    "then",
    "to",
    "trailing",
    "true",
    "union",
    "unique",
    "user",
    "using",
    "variadic",
    "verbose",
    "when",
    "where",
    "window",
    "with",
];

fn table_identifier(name: &str) -> String {
    let plain = |part: &str| {
        let mut bytes = part.bytes();
        bytes
            .next()
            .is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
            && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            && part.len() <= crate::sql_lex::MAX_IDENTIFIER_BYTES
            && !RESERVED_WORDS.contains(&part)
    };
    name.split('.')
        .map(str::trim)
        .map(|part| {
            if plain(part) {
                part.to_string()
            } else {
                quote_identifier(part)
            }
        })
        .collect::<Vec<_>>()
        .join(".")
}

fn filter_operator(op: &str) -> Option<FilterOperator> {
    Some(match op {
        "eq" => FilterOperator::Eq,
        "ne" => FilterOperator::Ne,
        "gt" => FilterOperator::Gt,
        "gte" => FilterOperator::Gte,
        "lt" => FilterOperator::Lt,
        "lte" => FilterOperator::Lte,
        "contains" => FilterOperator::Contains,
        "startsWith" => FilterOperator::StartsWith,
        "endsWith" => FilterOperator::EndsWith,
        "in" => FilterOperator::In,
        "notIn" => FilterOperator::NotIn,
        "isNull" => FilterOperator::IsNull,
        _ => return None,
    })
}

/// Convert `value` into a typed [`ParamValue`] guided by the target column's
/// [`GraphQLScalar`] (ensuring `Int`/`Boolean`/`Float` columns bind typed
/// parameters even when GraphQL `ID` or string literals are passed).
fn scalar_param_of(value: &serde_json::Value, scalar: Option<&GraphQLScalar>) -> ParamValue {
    match value {
        serde_json::Value::Null => ParamValue::Null,
        serde_json::Value::Bool(b) => ParamValue::Bool(*b),
        serde_json::Value::Number(n) => match n.as_i64() {
            Some(i) => ParamValue::Int(i),
            None => ParamValue::Float(n.as_f64().unwrap_or(0.0)),
        },
        serde_json::Value::String(s) => match scalar {
            Some(GraphQLScalar::Int | GraphQLScalar::BigInt) => match s.parse::<i64>() {
                Ok(i) => ParamValue::Int(i),
                Err(_) => ParamValue::Text(s.clone()),
            },
            Some(GraphQLScalar::Float) => match s.parse::<f64>() {
                Ok(f) => ParamValue::Float(f),
                Err(_) => ParamValue::Text(s.clone()),
            },
            Some(GraphQLScalar::Boolean) => match s.as_str() {
                "true" | "t" => ParamValue::Bool(true),
                "false" | "f" => ParamValue::Bool(false),
                _ => ParamValue::Text(s.clone()),
            },
            _ => ParamValue::Text(s.clone()),
        },
        other => ParamValue::Text(other.to_string()),
    }
}

fn build_filter_sql(expr: &FilterExpr, params: &mut Vec<ParamValue>) -> String {
    match expr {
        FilterExpr::And(items) => {
            let rendered: Vec<String> = items.iter().map(|e| build_filter_sql(e, params)).collect();
            format!("({})", rendered.join(" AND "))
        }
        FilterExpr::Or(items) => {
            let rendered: Vec<String> = items.iter().map(|e| build_filter_sql(e, params)).collect();
            format!("({})", rendered.join(" OR "))
        }
        FilterExpr::Leaf(filter) => {
            let column = quote_identifier(&filter.column);
            match filter.operator {
                FilterOperator::IsNull => {
                    let negate = matches!(filter.value, serde_json::Value::Bool(false));
                    format!(
                        "{column} {}",
                        if negate { "IS NOT NULL" } else { "IS NULL" }
                    )
                }
                FilterOperator::IsNotNull => format!("{column} IS NOT NULL"),
                FilterOperator::In | FilterOperator::NotIn => {
                    let values = filter.value.as_array().cloned().unwrap_or_default();
                    if values.is_empty() {
                        return if filter.operator == FilterOperator::In {
                            "false".to_string()
                        } else {
                            "true".to_string()
                        };
                    }
                    let placeholders = values
                        .iter()
                        .map(|v| {
                            params.push(scalar_param_of(v, filter.scalar.as_ref()));
                            format!("${}", params.len())
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("{column} {} ({placeholders})", filter.operator.to_sql())
                }
                op => {
                    let value = match (op, &filter.value) {
                        (FilterOperator::Contains, serde_json::Value::String(s)) => {
                            ParamValue::Text(format!("%{s}%"))
                        }
                        (FilterOperator::StartsWith, serde_json::Value::String(s)) => {
                            ParamValue::Text(format!("{s}%"))
                        }
                        (FilterOperator::EndsWith, serde_json::Value::String(s)) => {
                            ParamValue::Text(format!("%{s}"))
                        }
                        (_, v) => scalar_param_of(v, filter.scalar.as_ref()),
                    };
                    params.push(value);
                    format!("{column} {} ${}", op.to_sql(), params.len())
                }
            }
        }
    }
}

fn select_sql(
    plan: &TablePlan,
    restrict: Option<(&str, &[ParamValue])>,
) -> (String, Vec<ParamValue>, Vec<String>) {
    let mut columns = returning_columns(plan);
    if let Some((column, _)) = restrict {
        if columns == [String::new()] {
            columns.clear();
        }
        if !columns.iter().any(|x| x == column) {
            columns.push(column.to_string());
        }
    }
    let select = format_returning(&columns);
    let mut params = Vec::new();
    let mut conditions = Vec::new();
    if let Some(expr) = &plan.where_expr {
        conditions.push(build_filter_sql(expr, &mut params));
    }
    if let Some((column, values)) = restrict {
        let placeholders = values
            .iter()
            .map(|v| {
                params.push(v.clone());
                format!("${}", params.len())
            })
            .collect::<Vec<_>>()
            .join(", ");
        conditions.push(format!("{} IN ({placeholders})", quote_identifier(column)));
    }
    let mut sql = format!("SELECT {select} FROM {}", table_identifier(&plan.sql_name));
    if !conditions.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&conditions.join(" AND "));
    }
    if let Some(limit) = plan.limit {
        sql.push_str(&format!(" LIMIT {limit}"));
    }
    if let Some(offset) = plan.offset {
        sql.push_str(&format!(" OFFSET {offset}"));
    }
    (sql, params, columns)
}

fn shape_row(
    plan: &TablePlan,
    mut row: serde_json::Map<String, serde_json::Value>,
    children: &[HashMap<String, Vec<serde_json::Map<String, serde_json::Value>>>],
    group_by: Option<&str>,
) -> serde_json::Map<String, serde_json::Value> {
    let mut out = serde_json::Map::with_capacity(plan.outputs.len() + plan.relations.len());
    for output in &plan.outputs {
        let value = match &output.column {
            None => serde_json::Value::String(plan.type_name.clone()),
            Some(column) => row.get(column).cloned().unwrap_or(serde_json::Value::Null),
        };
        out.insert(output.key.clone(), value);
    }
    for (relation, grouped) in plan.relations.iter().zip(children) {
        let matches = row
            .get(&relation.parent_column)
            .and_then(key_text)
            .and_then(|key| grouped.get(&key));
        let value = if relation.many {
            let rows = matches.cloned().unwrap_or_default();
            let skip = relation.offset.unwrap_or(0);
            let take = relation.limit.unwrap_or(usize::MAX);
            serde_json::Value::Array(
                rows.into_iter()
                    .skip(skip)
                    .take(take)
                    .map(serde_json::Value::Object)
                    .collect(),
            )
        } else {
            matches
                .and_then(|rows| rows.first().cloned())
                .map(serde_json::Value::Object)
                .unwrap_or(serde_json::Value::Null)
        };
        out.insert(relation.key.clone(), value);
    }
    if let Some(column) = group_by {
        if let Some(value) = row.remove(column) {
            out.insert(hidden(column), value);
        }
    }
    out
}

fn cell_to_json(v: &crate::backend::TextValue, scalar: &GraphQLScalar) -> serde_json::Value {
    let text = match v {
        crate::backend::TextValue::Null => return serde_json::Value::Null,
        crate::backend::TextValue::Text(s) => s,
    };
    let native = match scalar {
        GraphQLScalar::Int => text.parse::<i64>().ok().map(serde_json::Value::from),
        GraphQLScalar::Float => text
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(serde_json::Value::Number),
        GraphQLScalar::Boolean => match text.as_str() {
            "t" | "true" => Some(serde_json::Value::Bool(true)),
            "f" | "false" => Some(serde_json::Value::Bool(false)),
            _ => None,
        },
        GraphQLScalar::JSON => serde_json::from_str(text).ok(),
        _ => None,
    };
    native.unwrap_or_else(|| serde_json::Value::String(text.clone()))
}

fn cache_extension(outcomes: &[crate::gateway_cache::CacheOutcome]) -> serde_json::Value {
    use crate::gateway_cache::CacheOutcome;
    let count = |o: CacheOutcome| outcomes.iter().filter(|x| **x == o).count();
    serde_json::json!({
        "statements": outcomes.iter().map(|o| o.as_str()).collect::<Vec<_>>(),
        "hits": count(CacheOutcome::Hit),
        "misses": count(CacheOutcome::Miss),
        "bypasses": count(CacheOutcome::Bypass),
    })
}

impl Clone for GraphQLEngine {
    fn clone(&self) -> Self {
        let snapshot = self.snapshot.load_full();
        Self {
            config: self.config.clone(),
            initial_schema: self.initial_schema.clone(),
            snapshot: arc_swap::ArcSwap::new(snapshot),
            read_only: self.read_only,
            validator: QueryValidator::new(self.config.clone()),
            metrics: self.metrics.clone(),
            backend: self.backend.clone(),
            policy: self.policy.clone(),
            pool: self.pool.clone(),
            result_caps: self.result_caps,
            #[cfg(feature = "query-cache")]
            result_cache: self.result_cache.clone(),
            parsed_docs: parking_lot::Mutex::new(ParsedDocCache::default()),
        }
    }
}

type TableRowsFuture<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<Vec<serde_json::Map<String, serde_json::Value>>, GraphQLError>,
            > + Send
            + 'a,
    >,
>;

/// Error returned when a SQL-executing query runs on an offline `GraphQLEngine`.
const NO_BACKEND_ERROR: &str =
    "no backend attached to the GraphQL engine: attach one with GraphQLEngine::with_backend";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graphql::introspector::{ColumnDefinition, GraphQLSchema};

    fn create_test_engine() -> GraphQLEngine {
        let config = GraphQLConfig::default();
        let schema = GraphQLSchema::new();
        GraphQLEngine::new(config, schema)
    }

    #[test]
    fn test_parse_simple_query() {
        let engine = create_test_engine();
        let query = "query { users { id name } }";

        let doc = engine.parse(query).unwrap();
        assert_eq!(doc.operation_type, OperationType::Query);
        assert_eq!(doc.selections.len(), 1);
        assert_eq!(doc.selections[0].name, "users");
        assert_eq!(doc.selections[0].selections.len(), 2);
    }

    #[tokio::test]
    async fn execute_without_backend_is_refused() {
        let tabledef = TableDefinition {
            name: "gqlitem".to_string(),
            schema: "public".to_string(),
            columns: vec![ColumnDefinition {
                name: "id".to_string(),
                data_type: "text".to_string(),
                nullable: true,
                is_primary_key: true,
                has_default: false,
            }],
            foreign_keys: Vec::new(),
        };
        let schema = SchemaIntrospector::new().build_schema(&[tabledef]);
        let engine = GraphQLEngine::new(GraphQLConfig::default(), schema);
        let resp = engine
            .execute(GraphQLRequest::new("{ gqlitems { id } }"))
            .await;
        assert!(resp.data.is_none(), "no data without a backend");
        let errors = resp.errors.expect("an error without a backend");
        assert_eq!(errors.len(), 1);
        assert!(
            errors[0].to_string().contains("no backend attached"),
            "{:?}",
            errors
        );
        assert!(engine.execute_sql_for_test("SELECT 1").await.is_err());
    }

    #[test]
    fn test_parse_named_query() {
        let engine = create_test_engine();
        let query = "query GetUsers { users { id } }";

        let doc = engine.parse(query).unwrap();
        assert_eq!(doc.operation_name, Some("GetUsers".to_string()));
    }

    #[test]
    fn test_parse_mutation() {
        let engine = create_test_engine();
        let query = "mutation { createUser(name: \"test\") { id } }";

        let doc = engine.parse(query).unwrap();
        assert_eq!(doc.operation_type, OperationType::Mutation);
    }

    #[test]
    fn test_parse_with_arguments() {
        let engine = create_test_engine();
        let query = "{ user(id: \"123\") { name } }";

        let doc = engine.parse(query).unwrap();
        let user_selection = &doc.selections[0];
        assert_eq!(user_selection.name, "user");
        assert!(user_selection.arguments.contains_key("id"));
    }

    #[test]
    fn test_parse_with_alias() {
        let engine = create_test_engine();
        let query = "{ myUser: user(id: \"123\") { name } }";

        let doc = engine.parse(query).unwrap();
        let selection = &doc.selections[0];
        assert_eq!(selection.alias, Some("myUser".to_string()));
        assert_eq!(selection.name, "user");
        assert_eq!(selection.response_key(), "myUser");
    }

    #[test]
    fn test_graphql_request_builder() {
        let request = GraphQLRequest::new("{ users { id } }")
            .with_operation("GetUsers")
            .var("limit", 10);

        assert_eq!(request.query, "{ users { id } }");
        assert_eq!(request.operation_name, Some("GetUsers".to_string()));
        assert!(request.variables.unwrap().contains_key("limit"));
    }

    #[test]
    fn test_graphql_response_success() {
        let response = GraphQLResponse::success(serde_json::json!({"users": []}));

        assert!(response.data.is_some());
        assert!(!response.has_errors());
    }

    #[test]
    fn test_graphql_response_error() {
        let error = GraphQLError::parse_error("Syntax error");
        let response = GraphQLResponse::error(error);

        assert!(response.data.is_none());
        assert!(response.has_errors());
    }

    #[test]
    fn test_graphql_error_to_json() {
        let error = GraphQLError::validation_error("Field not found")
            .with_location(1, 10)
            .with_path(vec![PathSegment::Field("users".to_string())]);

        let json = error.to_json();
        assert_eq!(json["message"], "Field not found");
        assert!(json["locations"].is_array());
        assert!(json["path"].is_array());
    }

    #[test]
    fn test_parse_nested_selections() {
        let engine = create_test_engine();
        let query = "{ users { id posts { title comments { content } } } }";

        let doc = engine.parse(query).unwrap();
        let users = &doc.selections[0];
        assert_eq!(users.selections.len(), 2);

        let posts = &users.selections[1];
        assert_eq!(posts.name, "posts");
        assert_eq!(posts.selections.len(), 2);
    }

    #[test]
    fn test_parse_value() {
        let engine = create_test_engine();

        assert_eq!(engine.parse_value("null").unwrap(), serde_json::Value::Null);
        assert_eq!(
            engine.parse_value("true").unwrap(),
            serde_json::Value::Bool(true)
        );
        assert_eq!(
            engine.parse_value("false").unwrap(),
            serde_json::Value::Bool(false)
        );
        assert_eq!(
            engine.parse_value("\"hello\"").unwrap(),
            serde_json::Value::String("hello".to_string())
        );
        assert_eq!(engine.parse_value("42").unwrap(), serde_json::json!(42));
    }

    #[test]
    fn recursive_parser_handles_nested_objects_lists_escapes_comments_and_variables() {
        let raw = parse_raw_document(
            r#"
            # Leading comment with { unbalanced braces }
            query GetOrders($status: String! = "open", $ids: [Int!]) {
                openOrders: orders(
                    where: {
                        status: { eq: $status }
                        id: { in: $ids }
                        note: { contains: "quote \" \\ \n \u0041" }
                    }
                    limit: 5
                ) {
                    ...OrderFields
                }
            }
            fragment OrderFields on Orders {
                id
                status
            }
            "#,
        )
        .unwrap();

        let mut vars = HashMap::new();
        vars.insert("ids".to_string(), serde_json::json!([10, 20]));
        let bound = bind_document(&raw, Some("GetOrders"), Some(&vars), true).unwrap();
        assert_eq!(bound.operation_name.as_deref(), Some("GetOrders"));
        let sel = &bound.selections[0];
        assert_eq!(sel.response_key(), "openOrders");
        assert_eq!(sel.selections.len(), 2);
        let w = &sel.arguments["where"];
        assert_eq!(w["status"]["eq"], "open");
        assert_eq!(w["id"]["in"], serde_json::json!([10, 20]));
        assert_eq!(w["note"]["contains"], "quote \" \\ \n A");
    }

    #[tokio::test]
    async fn introspection_supports_graphiql_fragments_and_omits_mutation_when_read_only() {
        let orders = TableDefinition::new("orders")
            .column(ColumnDefinition::new("id", "serial").primary_key())
            .column(ColumnDefinition::new("status", "text").nullable(false));
        let ro_engine = GraphQLEngine::from_tables_with_mode(
            GraphQLConfig::default(),
            std::slice::from_ref(&orders),
            true,
        );
        assert!(!ro_engine.generate_sdl().contains("type Mutation"));
        assert!(!ro_engine.generate_sdl().contains("orderss"));

        let q = r#"
            query IntrospectionQuery {
                __schema {
                    queryType { name }
                    mutationType { name }
                    types {
                        kind
                        name
                        fields(includeDeprecated: true) {
                            name
                            type { ...TypeRef }
                        }
                    }
                }
                orderType: __type(name: "Orders") {
                    kind
                    name
                    fields { name }
                }
            }
            fragment TypeRef on __Type {
                kind
                name
                ofType {
                    kind
                    name
                    ofType {
                        kind
                        name
                        ofType {
                            kind
                            name
                        }
                    }
                }
            }
        "#;
        let resp = ro_engine.execute(GraphQLRequest::new(q)).await;
        assert!(!resp.has_errors(), "{:?}", resp.errors);
        let data = resp.data.unwrap();
        assert_eq!(data["__schema"]["queryType"]["name"], "Query");
        assert!(data["__schema"]["mutationType"].is_null());
        assert_eq!(data["orderType"]["name"], "Orders");

        // Rejects mutation when read_only = true
        let mut_resp = ro_engine
            .execute(GraphQLRequest::new(
                r#"mutation { createOrders(input: { status: "new" }) { id } }"#,
            ))
            .await;
        assert!(mut_resp.has_errors());

        // Exposes Mutation in __schema and SDL when read_only = false
        let rw_engine =
            GraphQLEngine::from_tables_with_mode(GraphQLConfig::default(), &[orders], false);
        assert!(rw_engine.generate_sdl().contains("type Mutation"));
        let rw_resp = rw_engine.execute(GraphQLRequest::new(q)).await;
        let rw_data = rw_resp.data.unwrap();
        assert_eq!(rw_data["__schema"]["mutationType"]["name"], "Mutation");
    }
}
