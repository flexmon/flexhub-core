//! Avro schema walker for auto-flatten plan generation.
//!
//! Walks an Avro schema tree and automatically determines:
//! 1. Which arrays to unnest → separate output tables
//! 2. Which records to inline-flatten → dot-prefixed columns
//! 3. Which enums to dictionary-encode → *Flex dictionaries
//! 4. Which fixed types to map → u8/u16/u32/u64
//!
//! This is the 10× leverage: auto-generate column mappings from the schema
//! instead of writing 200+ line YAML per topic.

use apache_avro::Schema as AvroSchema;
use tracing::info;

/// Result of walking an Avro schema — the auto-generated flatten plan.
#[derive(Debug, Clone)]
pub struct FlattenPlan {
    pub tables: Vec<OutputTable>,
}

/// A single output table generated from the schema walk.
#[derive(Debug, Clone)]
pub struct OutputTable {
    pub name: String,
    pub unnest_path: String,
    pub columns: Vec<OutputColumn>,
    pub parent_fk: Option<String>,
}

/// A column in an output table.
#[derive(Debug, Clone)]
pub struct OutputColumn {
    pub name: String,
    pub avro_path: String,
    pub column_type: ColumnType,
}

#[derive(Debug, Clone)]
pub enum ColumnType {
    Primitive(String),     // i32, i64, f64, string, bool
    Enum(Vec<String>),     // enum symbols → dictionary
    Fixed(usize),          // fixed(n) → u8/u16/u32/u64
    InlineRecord(String),  // dot-prefixed from inline-flattened record
}

/// Walk an Avro schema and generate a flatten plan.
///
/// ```text
/// walk(node, path="", depth=0):
///   case RECORD:      recurse fields
///   case ARRAY(RECORD): UNNEST → new output table
///   case RECORD:      INLINE FLATTEN → dot-prefixed columns
///   case ENUM:        DICTIONARY → *Flex dict encoding
///   case FIXED(n):    TYPE MAP → sized integer
///   case PRIMITIVE:   direct column
/// ```
pub fn walk_schema(
    schema: &AvroSchema,
    _primary_unnest: Option<&str>,
    max_unnest_depth: usize,
) -> FlattenPlan {
    let mut tables = Vec::new();
    let mut primary_columns = Vec::new();

    match schema {
        AvroSchema::Record(record) => {
            for field in &record.fields {
                walk_field(
                    &field.name,
                    &field.schema,
                    "",
                    0,
                    max_unnest_depth,
                    &mut primary_columns,
                    &mut tables,
                );
            }
        }
        _ => {
            info!("Top-level schema is not a Record, cannot auto-flatten");
        }
    }

    // Create the primary table from non-array fields
    if !primary_columns.is_empty() {
        tables.insert(
            0,
            OutputTable {
                name: "primary".to_string(),
                unnest_path: "".to_string(),
                columns: primary_columns,
                parent_fk: None,
            },
        );
    }

    info!(
        tables = tables.len(),
        "Schema walk complete"
    );

    FlattenPlan { tables }
}

fn walk_field(
    name: &str,
    schema: &AvroSchema,
    path: &str,
    depth: usize,
    max_depth: usize,
    current_columns: &mut Vec<OutputColumn>,
    tables: &mut Vec<OutputTable>,
) {
    let full_path = if path.is_empty() {
        name.to_string()
    } else {
        format!("{}.{}", path, name)
    };

    match schema {
        // Primitive types → direct column
        AvroSchema::Boolean
        | AvroSchema::Int
        | AvroSchema::Long
        | AvroSchema::Float
        | AvroSchema::Double
        | AvroSchema::String
        | AvroSchema::Bytes => {
            current_columns.push(OutputColumn {
                name: name.to_string(),
                avro_path: full_path,
                column_type: ColumnType::Primitive(avro_primitive_type(schema)),
            });
        }

        // Enum → dictionary column
        AvroSchema::Enum(enum_schema) => {
            let symbols: Vec<String> = enum_schema.symbols.clone();
            current_columns.push(OutputColumn {
                name: name.to_string(),
                avro_path: full_path,
                column_type: ColumnType::Enum(symbols),
            });
        }

        // Fixed → sized integer
        AvroSchema::Fixed(fixed) => {
            current_columns.push(OutputColumn {
                name: name.to_string(),
                avro_path: full_path,
                column_type: ColumnType::Fixed(fixed.size),
            });
        }

        // Record (single) → INLINE FLATTEN (dot-prefixed columns)
        AvroSchema::Record(record) => {
            for field in &record.fields {
                let inline_name = format!("{}_{}", name, field.name);
                walk_field(
                    &inline_name,
                    &field.schema,
                    &full_path,
                    depth,
                    max_depth,
                    current_columns,
                    tables,
                );
            }
        }

        // Array of Record → UNNEST (new output table)
        AvroSchema::Array(item_schema) => {
            let inner = &*item_schema.items;
            if depth < max_depth {
                if let AvroSchema::Record(inner_record) = inner {
                    let mut table_columns = Vec::new();

                    // Add foreign key to parent
                    table_columns.push(OutputColumn {
                        name: format!("_{}_idx", name),
                        avro_path: "".to_string(),
                        column_type: ColumnType::Primitive("i32".to_string()),
                    });

                    // Walk the inner record's fields
                    for field in &inner_record.fields {
                        walk_field(
                            &field.name,
                            &field.schema,
                            &format!("{}[]", full_path),
                            depth + 1,
                            max_depth,
                            &mut table_columns,
                            tables,
                        );
                    }

                    tables.push(OutputTable {
                        name: name.to_string(),
                        unnest_path: full_path.clone(),
                        columns: table_columns,
                        parent_fk: Some(format!("_{}_idx", name)),
                    });
                } else {
                    // Array of primitives → serialize as JSON
                    current_columns.push(OutputColumn {
                        name: name.to_string(),
                        avro_path: full_path,
                        column_type: ColumnType::Primitive("string".to_string()),
                    });
                }
            } else {
                // Max depth exceeded → aggregate
                current_columns.push(OutputColumn {
                    name: format!("{}_count", name),
                    avro_path: full_path,
                    column_type: ColumnType::Primitive("i32".to_string()),
                });
            }
        }

        // Union (nullable) → unwrap and recurse
        AvroSchema::Union(union_schema) => {
            for variant in union_schema.variants() {
                if !matches!(variant, AvroSchema::Null) {
                    walk_field(name, variant, path, depth, max_depth, current_columns, tables);
                    break;
                }
            }
        }

        // MAP → serialize as JSON string
        AvroSchema::Map(_) => {
            current_columns.push(OutputColumn {
                name: name.to_string(),
                avro_path: full_path,
                column_type: ColumnType::Primitive("string".to_string()),
            });
        }

        _ => {
            current_columns.push(OutputColumn {
                name: name.to_string(),
                avro_path: full_path,
                column_type: ColumnType::Primitive("string".to_string()),
            });
        }
    }
}

fn avro_primitive_type(schema: &AvroSchema) -> String {
    match schema {
        AvroSchema::Boolean => "bool".to_string(),
        AvroSchema::Int => "i32".to_string(),
        AvroSchema::Long => "i64".to_string(),
        AvroSchema::Float => "f32".to_string(),
        AvroSchema::Double => "f64".to_string(),
        AvroSchema::String => "string".to_string(),
        AvroSchema::Bytes => "bytes".to_string(),
        _ => "string".to_string(),
    }
}
