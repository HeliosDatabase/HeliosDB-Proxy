//! Standard GraphQL `__schema` and `__type(name: "...")` introspection
//! evaluator supporting GraphiQL, Insomnia, Apollo, and MCP clients.

use std::collections::HashMap;

use serde_json::{json, Map, Value};

use super::engine::{GraphQLError, ParsedSelection};
use super::introspector::{ArgumentDefinition, FieldType, GraphQLField, GraphQLSchema};
use super::GraphQLScalar;

#[derive(Debug, Clone)]
enum TypeRefMeta {
    Named { kind: &'static str, name: String },
    List(Box<TypeRefMeta>),
    NonNull(Box<TypeRefMeta>),
}

#[derive(Debug, Clone)]
struct ArgMeta {
    name: String,
    description: Option<String>,
    type_ref: TypeRefMeta,
    default_value: Option<String>,
}

#[derive(Debug, Clone)]
struct FieldMeta {
    name: String,
    description: Option<String>,
    args: Vec<ArgMeta>,
    type_ref: TypeRefMeta,
}

#[derive(Debug, Clone)]
struct TypeMeta {
    kind: &'static str,
    name: String,
    description: Option<String>,
    fields: Option<Vec<FieldMeta>>,
    input_fields: Option<Vec<ArgMeta>>,
    enum_values: Option<Vec<String>>,
}

struct Registry {
    order: Vec<String>,
    types: HashMap<String, TypeMeta>,
    has_mutation: bool,
}

impl Registry {
    fn from_schema(schema: &GraphQLSchema) -> Self {
        let mut reg = Self {
            order: Vec::new(),
            types: HashMap::new(),
            has_mutation: !schema.mutations.is_empty(),
        };

        for scalar in [
            "ID", "String", "Int", "Float", "Boolean", "DateTime", "Date", "Time", "JSON",
            "Decimal", "BigInt",
        ] {
            reg.insert(TypeMeta {
                kind: "SCALAR",
                name: scalar.to_string(),
                description: None,
                fields: None,
                input_fields: None,
                enum_values: None,
            });
        }

        // Scalar filter input types referenced by `<Type>Filter`
        for scalar in [
            GraphQLScalar::ID,
            GraphQLScalar::String,
            GraphQLScalar::Int,
            GraphQLScalar::Float,
            GraphQLScalar::Boolean,
            GraphQLScalar::DateTime,
            GraphQLScalar::Date,
            GraphQLScalar::Time,
            GraphQLScalar::JSON,
            GraphQLScalar::Decimal,
            GraphQLScalar::BigInt,
        ] {
            let s_name = scalar.to_sdl().to_string();
            let filter_name = format!("{s_name}Filter");
            let mut ops = vec![
                (
                    "eq",
                    TypeRefMeta::Named {
                        kind: "SCALAR",
                        name: s_name.clone(),
                    },
                ),
                (
                    "ne",
                    TypeRefMeta::Named {
                        kind: "SCALAR",
                        name: s_name.clone(),
                    },
                ),
                (
                    "gt",
                    TypeRefMeta::Named {
                        kind: "SCALAR",
                        name: s_name.clone(),
                    },
                ),
                (
                    "gte",
                    TypeRefMeta::Named {
                        kind: "SCALAR",
                        name: s_name.clone(),
                    },
                ),
                (
                    "lt",
                    TypeRefMeta::Named {
                        kind: "SCALAR",
                        name: s_name.clone(),
                    },
                ),
                (
                    "lte",
                    TypeRefMeta::Named {
                        kind: "SCALAR",
                        name: s_name.clone(),
                    },
                ),
                (
                    "in",
                    TypeRefMeta::List(Box::new(TypeRefMeta::NonNull(Box::new(
                        TypeRefMeta::Named {
                            kind: "SCALAR",
                            name: s_name.clone(),
                        },
                    )))),
                ),
                (
                    "notIn",
                    TypeRefMeta::List(Box::new(TypeRefMeta::NonNull(Box::new(
                        TypeRefMeta::Named {
                            kind: "SCALAR",
                            name: s_name.clone(),
                        },
                    )))),
                ),
                (
                    "isNull",
                    TypeRefMeta::Named {
                        kind: "SCALAR",
                        name: "Boolean".to_string(),
                    },
                ),
            ];
            if matches!(scalar, GraphQLScalar::String) {
                for op in ["contains", "startsWith", "endsWith"] {
                    ops.push((
                        op,
                        TypeRefMeta::Named {
                            kind: "SCALAR",
                            name: "String".to_string(),
                        },
                    ));
                }
            }
            let input_fields = ops
                .into_iter()
                .map(|(name, type_ref)| ArgMeta {
                    name: name.to_string(),
                    description: None,
                    type_ref,
                    default_value: None,
                })
                .collect();
            reg.insert(TypeMeta {
                kind: "INPUT_OBJECT",
                name: filter_name,
                description: None,
                fields: None,
                input_fields: Some(input_fields),
                enum_values: None,
            });
        }

        for en in &schema.enum_types {
            reg.insert(TypeMeta {
                kind: "ENUM",
                name: en.name.clone(),
                description: None,
                fields: None,
                input_fields: None,
                enum_values: Some(en.values.clone()),
            });
        }

        let kind_of = |name: &str, schema: &GraphQLSchema| -> &'static str {
            if matches!(
                name,
                "ID" | "String"
                    | "Int"
                    | "Float"
                    | "Boolean"
                    | "DateTime"
                    | "Date"
                    | "Time"
                    | "JSON"
                    | "Decimal"
                    | "BigInt"
            ) {
                "SCALAR"
            } else if schema.enum_types.iter().any(|e| e.name == name) {
                "ENUM"
            } else if schema.input_types.iter().any(|i| i.name == name) || name.ends_with("Filter")
            {
                "INPUT_OBJECT"
            } else {
                "OBJECT"
            }
        };

        for t in &schema.types {
            let mut fields = Vec::new();
            for f in &t.fields {
                fields.push(FieldMeta {
                    name: f.name.clone(),
                    description: f.description.clone(),
                    args: Vec::new(),
                    type_ref: field_type_meta(&f.graphql_type, f.nullable, schema, &kind_of),
                });
            }
            for rel in schema.get_relationships_for(&t.name) {
                let target_ref = TypeRefMeta::Named {
                    kind: "OBJECT",
                    name: rel.to_type.clone(),
                };
                let (type_ref, args) = if rel.relation_type.is_list() {
                    let list = TypeRefMeta::NonNull(Box::new(TypeRefMeta::List(Box::new(
                        TypeRefMeta::NonNull(Box::new(target_ref)),
                    ))));
                    let args = vec![
                        ArgMeta {
                            name: "limit".to_string(),
                            description: None,
                            type_ref: TypeRefMeta::Named {
                                kind: "SCALAR",
                                name: "Int".to_string(),
                            },
                            default_value: None,
                        },
                        ArgMeta {
                            name: "offset".to_string(),
                            description: None,
                            type_ref: TypeRefMeta::Named {
                                kind: "SCALAR",
                                name: "Int".to_string(),
                            },
                            default_value: None,
                        },
                    ];
                    (list, args)
                } else {
                    (target_ref, Vec::new())
                };
                fields.push(FieldMeta {
                    name: rel.field_name.clone(),
                    description: None,
                    args,
                    type_ref,
                });
            }
            reg.insert(TypeMeta {
                kind: "OBJECT",
                name: t.name.clone(),
                description: t.description.clone(),
                fields: Some(fields),
                input_fields: None,
                enum_values: None,
            });
        }

        for input in &schema.input_types {
            let input_fields = input
                .fields
                .iter()
                .map(|f: &GraphQLField| ArgMeta {
                    name: f.name.clone(),
                    description: f.description.clone(),
                    type_ref: field_type_meta(&f.graphql_type, f.nullable, schema, &kind_of),
                    default_value: None,
                })
                .collect();
            reg.insert(TypeMeta {
                kind: "INPUT_OBJECT",
                name: input.name.clone(),
                description: None,
                fields: None,
                input_fields: Some(input_fields),
                enum_values: None,
            });
        }

        // Query root type
        let query_fields = schema
            .queries
            .iter()
            .map(|q| {
                let base_kind = kind_of(&q.return_type, schema);
                let base = TypeRefMeta::Named {
                    kind: base_kind,
                    name: q.return_type.clone(),
                };
                let type_ref = if q.returns_list {
                    TypeRefMeta::NonNull(Box::new(TypeRefMeta::List(Box::new(
                        TypeRefMeta::NonNull(Box::new(base)),
                    ))))
                } else {
                    base
                };
                FieldMeta {
                    name: q.name.clone(),
                    description: None,
                    args: q
                        .arguments
                        .iter()
                        .map(|a| arg_meta(a, schema, &kind_of))
                        .collect(),
                    type_ref,
                }
            })
            .collect();
        reg.insert(TypeMeta {
            kind: "OBJECT",
            name: "Query".to_string(),
            description: None,
            fields: Some(query_fields),
            input_fields: None,
            enum_values: None,
        });

        // Mutation root type (omitted when read_only = true / mutations empty)
        if !schema.mutations.is_empty() {
            let mutation_fields = schema
                .mutations
                .iter()
                .map(|m| {
                    let base_kind = kind_of(&m.return_type, schema);
                    let base = TypeRefMeta::Named {
                        kind: base_kind,
                        name: m.return_type.clone(),
                    };
                    let type_ref = if m.non_null {
                        TypeRefMeta::NonNull(Box::new(base))
                    } else {
                        base
                    };
                    FieldMeta {
                        name: m.name.clone(),
                        description: None,
                        args: m
                            .arguments
                            .iter()
                            .map(|a| arg_meta(a, schema, &kind_of))
                            .collect(),
                        type_ref,
                    }
                })
                .collect();
            reg.insert(TypeMeta {
                kind: "OBJECT",
                name: "Mutation".to_string(),
                description: None,
                fields: Some(mutation_fields),
                input_fields: None,
                enum_values: None,
            });
        }

        reg
    }

    fn insert(&mut self, meta: TypeMeta) {
        if !self.types.contains_key(&meta.name) {
            self.order.push(meta.name.clone());
        }
        self.types.insert(meta.name.clone(), meta);
    }
}

fn field_type_meta(
    ft: &FieldType,
    nullable: bool,
    schema: &GraphQLSchema,
    kind_of: &dyn Fn(&str, &GraphQLSchema) -> &'static str,
) -> TypeRefMeta {
    let inner = match ft {
        FieldType::Scalar(s) => TypeRefMeta::Named {
            kind: "SCALAR",
            name: s.to_sdl().to_string(),
        },
        FieldType::Object(name) => TypeRefMeta::Named {
            kind: kind_of(name, schema),
            name: name.clone(),
        },
        FieldType::List(elem) => {
            TypeRefMeta::List(Box::new(field_type_meta(elem, true, schema, kind_of)))
        }
        FieldType::NonNull(elem) => {
            return TypeRefMeta::NonNull(Box::new(field_type_meta(elem, true, schema, kind_of)));
        }
    };
    if nullable {
        inner
    } else {
        TypeRefMeta::NonNull(Box::new(inner))
    }
}

fn arg_meta(
    arg: &ArgumentDefinition,
    schema: &GraphQLSchema,
    kind_of: &dyn Fn(&str, &GraphQLSchema) -> &'static str,
) -> ArgMeta {
    ArgMeta {
        name: arg.name.clone(),
        description: None,
        type_ref: field_type_meta(&arg.graphql_type, arg.nullable, schema, kind_of),
        default_value: arg.default_value.as_ref().map(|v| v.to_string()),
    }
}

/// Evaluate `__schema { ... }` against `schema`.
pub(crate) fn eval_schema(
    selection: &ParsedSelection,
    schema: &GraphQLSchema,
) -> Result<Value, GraphQLError> {
    let reg = Registry::from_schema(schema);
    let mut out = Map::new();
    for sel in &selection.selections {
        let key = sel.response_key().to_string();
        let val = match sel.name.as_str() {
            "__typename" => Value::String("__Schema".to_string()),
            "description" => Value::Null,
            "queryType" => match reg.types.get("Query") {
                Some(t) => project_named_type(t, &sel.selections, &reg),
                None => json!({ "name": "Query" }),
            },
            "mutationType" => {
                if reg.has_mutation {
                    match reg.types.get("Mutation") {
                        Some(t) => project_named_type(t, &sel.selections, &reg),
                        None => Value::Null,
                    }
                } else {
                    Value::Null
                }
            }
            "subscriptionType" => Value::Null,
            "directives" => Value::Array(project_directives(&sel.selections, &reg)),
            "types" => {
                let arr = reg
                    .order
                    .iter()
                    .filter_map(|name| reg.types.get(name))
                    .map(|t| project_named_type(t, &sel.selections, &reg))
                    .collect();
                Value::Array(arr)
            }
            other => {
                return Err(GraphQLError::validation_error(format!(
                    "Cannot query field '{other}' on type '__Schema'"
                )));
            }
        };
        out.insert(key, val);
    }
    Ok(Value::Object(out))
}

/// Evaluate `__type(name: "...") { ... }` against `schema`.
pub(crate) fn eval_type(
    selection: &ParsedSelection,
    schema: &GraphQLSchema,
) -> Result<Value, GraphQLError> {
    let name = selection
        .arguments
        .get("name")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            GraphQLError::validation_error(
                "Field '__type' argument 'name' of type 'String!' is required",
            )
        })?;
    let reg = Registry::from_schema(schema);
    let Some(meta) = reg.types.get(name) else {
        return Ok(Value::Null);
    };
    Ok(project_named_type(meta, &selection.selections, &reg))
}

fn project_named_type(meta: &TypeMeta, selections: &[ParsedSelection], reg: &Registry) -> Value {
    let mut out = Map::new();
    for sel in selections {
        let key = sel.response_key().to_string();
        let val = match sel.name.as_str() {
            "__typename" => Value::String("__Type".to_string()),
            "kind" => Value::String(meta.kind.to_string()),
            "name" => Value::String(meta.name.clone()),
            "description" => meta
                .description
                .as_ref()
                .map(|d| Value::String(d.clone()))
                .unwrap_or(Value::Null),
            "ofType" => Value::Null,
            "interfaces" => {
                if meta.kind == "OBJECT" {
                    Value::Array(Vec::new())
                } else {
                    Value::Null
                }
            }
            "possibleTypes" => Value::Null,
            "specifiedByURL" | "specifiedByUrl" | "isOneOf" => Value::Null,
            "fields" => match &meta.fields {
                Some(fields) => Value::Array(
                    fields
                        .iter()
                        .map(|f| project_field(f, &sel.selections, reg))
                        .collect(),
                ),
                None => Value::Null,
            },
            "inputFields" => match &meta.input_fields {
                Some(inputs) => Value::Array(
                    inputs
                        .iter()
                        .map(|a| project_input_value(a, &sel.selections, reg))
                        .collect(),
                ),
                None => Value::Null,
            },
            "enumValues" => match &meta.enum_values {
                Some(vals) => Value::Array(
                    vals.iter()
                        .map(|v| project_enum_value(v, &sel.selections))
                        .collect(),
                ),
                None => Value::Null,
            },
            _ => Value::Null,
        };
        out.insert(key, val);
    }
    Value::Object(out)
}

fn project_type_ref(tref: &TypeRefMeta, selections: &[ParsedSelection], reg: &Registry) -> Value {
    match tref {
        TypeRefMeta::Named { kind, name } => {
            if let Some(meta) = reg.types.get(name) {
                project_named_type(meta, selections, reg)
            } else {
                let fallback = TypeMeta {
                    kind,
                    name: name.clone(),
                    description: None,
                    fields: None,
                    input_fields: None,
                    enum_values: None,
                };
                project_named_type(&fallback, selections, reg)
            }
        }
        TypeRefMeta::List(inner) => project_wrapper("LIST", inner, selections, reg),
        TypeRefMeta::NonNull(inner) => project_wrapper("NON_NULL", inner, selections, reg),
    }
}

fn project_wrapper(
    wrapper_kind: &'static str,
    inner: &TypeRefMeta,
    selections: &[ParsedSelection],
    reg: &Registry,
) -> Value {
    let mut out = Map::new();
    for sel in selections {
        let key = sel.response_key().to_string();
        let val = match sel.name.as_str() {
            "__typename" => Value::String("__Type".to_string()),
            "kind" => Value::String(wrapper_kind.to_string()),
            "name" | "description" | "fields" | "inputFields" | "interfaces" | "enumValues"
            | "possibleTypes" | "specifiedByURL" | "specifiedByUrl" | "isOneOf" => Value::Null,
            "ofType" => project_type_ref(inner, &sel.selections, reg),
            _ => Value::Null,
        };
        out.insert(key, val);
    }
    Value::Object(out)
}

fn project_field(field: &FieldMeta, selections: &[ParsedSelection], reg: &Registry) -> Value {
    let mut out = Map::new();
    for sel in selections {
        let key = sel.response_key().to_string();
        let val = match sel.name.as_str() {
            "__typename" => Value::String("__Field".to_string()),
            "name" => Value::String(field.name.clone()),
            "description" => field
                .description
                .as_ref()
                .map(|d| Value::String(d.clone()))
                .unwrap_or(Value::Null),
            "args" => Value::Array(
                field
                    .args
                    .iter()
                    .map(|a| project_input_value(a, &sel.selections, reg))
                    .collect(),
            ),
            "type" => project_type_ref(&field.type_ref, &sel.selections, reg),
            "isDeprecated" => Value::Bool(false),
            "deprecationReason" => Value::Null,
            _ => Value::Null,
        };
        out.insert(key, val);
    }
    Value::Object(out)
}

fn project_input_value(arg: &ArgMeta, selections: &[ParsedSelection], reg: &Registry) -> Value {
    let mut out = Map::new();
    for sel in selections {
        let key = sel.response_key().to_string();
        let val = match sel.name.as_str() {
            "__typename" => Value::String("__InputValue".to_string()),
            "name" => Value::String(arg.name.clone()),
            "description" => arg
                .description
                .as_ref()
                .map(|d| Value::String(d.clone()))
                .unwrap_or(Value::Null),
            "type" => project_type_ref(&arg.type_ref, &sel.selections, reg),
            "defaultValue" => arg
                .default_value
                .as_ref()
                .map(|d| Value::String(d.clone()))
                .unwrap_or(Value::Null),
            "isDeprecated" => Value::Bool(false),
            "deprecationReason" => Value::Null,
            _ => Value::Null,
        };
        out.insert(key, val);
    }
    Value::Object(out)
}

fn project_enum_value(name: &str, selections: &[ParsedSelection]) -> Value {
    let mut out = Map::new();
    for sel in selections {
        let key = sel.response_key().to_string();
        let val = match sel.name.as_str() {
            "__typename" => Value::String("__EnumValue".to_string()),
            "name" => Value::String(name.to_string()),
            "description" | "deprecationReason" => Value::Null,
            "isDeprecated" => Value::Bool(false),
            _ => Value::Null,
        };
        out.insert(key, val);
    }
    Value::Object(out)
}

fn project_directives(selections: &[ParsedSelection], reg: &Registry) -> Vec<Value> {
    let bool_non_null = TypeRefMeta::NonNull(Box::new(TypeRefMeta::Named {
        kind: "SCALAR",
        name: "Boolean".to_string(),
    }));
    let if_arg = ArgMeta {
        name: "if".to_string(),
        description: None,
        type_ref: bool_non_null,
        default_value: None,
    };
    let defs = [
        (
            "include",
            vec!["FIELD", "FRAGMENT_SPREAD", "INLINE_FRAGMENT"],
            vec![if_arg.clone()],
        ),
        (
            "skip",
            vec!["FIELD", "FRAGMENT_SPREAD", "INLINE_FRAGMENT"],
            vec![if_arg],
        ),
    ];
    defs.into_iter()
        .map(|(name, locs, args)| {
            let mut out = Map::new();
            for sel in selections {
                let key = sel.response_key().to_string();
                let val = match sel.name.as_str() {
                    "__typename" => Value::String("__Directive".to_string()),
                    "name" => Value::String(name.to_string()),
                    "description" => Value::Null,
                    "locations" => Value::Array(
                        locs.iter()
                            .map(|l| Value::String((*l).to_string()))
                            .collect(),
                    ),
                    "args" => Value::Array(
                        args.iter()
                            .map(|a| project_input_value(a, &sel.selections, reg))
                            .collect(),
                    ),
                    "isRepeatable" => Value::Bool(false),
                    _ => Value::Null,
                };
                out.insert(key, val);
            }
            Value::Object(out)
        })
        .collect()
}
