use crate::test_database;
use adbc_clickhouse::options;
use adbc_core::error::Status;
use adbc_core::options::OptionStatement;
use adbc_core::{Connection, Database, Optionable, Statement};
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{
    RecordBatch, RecordBatchIterator, RecordBatchReader, create_array, record_batch,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use std::collections::HashMap;

/// `get_table_schema()` adds `CLICKHOUSE:type` metadata to each field, `execute_schema()` does not.
fn without_clickhouse_type(schema: &Schema) -> Schema {
    Schema::new(
        schema
            .fields()
            .iter()
            .map(|field| {
                let mut field = field.as_ref().clone();
                field.metadata_mut().remove("CLICKHOUSE:type");
                field
            })
            .collect::<Vec<_>>(),
    )
}

#[test]
fn select() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut statement = conn.new_statement().unwrap();
    statement
        .set_sql_query(
            "SELECT \
             toInt32(-1) AS i32, \
             toUInt64(1) AS u64, \
             toFloat64(1.5) AS f64, \
             true AS bool, \
             'foo' AS str, \
             toNullable('bar') AS nullable_str, \
             toLowCardinality('baz') AS low_car_str, \
             toDecimal32(1, 4) AS decimal32, \
             toDecimal64(1, 8) AS decimal64, \
             toDecimal128(1, 12) AS decimal128, \
             toDateTime64('2026-01-01 00:00:00', 3, 'UTC') AS datetime64, \
             [1, 2, 3] AS array",
        )
        .unwrap();

    let schema = statement.execute_schema().unwrap();

    let expected = Schema::new(vec![
        Field::new("i32", DataType::Int32, false),
        Field::new("u64", DataType::UInt64, false),
        Field::new("f64", DataType::Float64, false),
        Field::new("bool", DataType::Boolean, false),
        Field::new("str", DataType::Utf8, false),
        Field::new("nullable_str", DataType::Utf8, true),
        Field::new("low_car_str", DataType::Utf8, false),
        Field::new("decimal32", DataType::Decimal128(9, 4), false),
        Field::new("decimal64", DataType::Decimal128(18, 8), false),
        Field::new("decimal128", DataType::Decimal128(38, 12), false),
        Field::new(
            "datetime64",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            false,
        ),
        Field::new("array", DataType::new_list(DataType::UInt8, false), false),
    ]);

    assert_eq!(schema, expected);

    let reader = statement.execute().unwrap();
    assert_eq!(*reader.schema(), expected);
}

#[test]
fn temporary_table() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut create_table = conn.new_statement().unwrap();
    create_table
        .set_sql_query(
            "CREATE TEMPORARY TABLE execute_schema_temporary_table(\
             id UInt64, \
             name Nullable(String), \
             decimal32 Decimal(9, 4), \
             decimal64 Decimal(18, 8)\
             ) ENGINE = MergeTree ORDER BY id",
        )
        .unwrap();
    create_table.execute_update().unwrap();

    let mut statement = conn.new_statement().unwrap();
    statement
        .set_sql_query("SELECT * FROM execute_schema_temporary_table")
        .unwrap();

    let schema = statement.execute_schema().unwrap();

    assert_eq!(
        schema,
        Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("decimal32", DataType::Decimal128(9, 4), false),
            Field::new("decimal64", DataType::Decimal128(18, 8), false),
        ])
    );

    assert_eq!(
        schema,
        without_clickhouse_type(
            &conn
                .get_table_schema(None, None, "execute_schema_temporary_table")
                .unwrap()
        )
    );
}

#[test]
fn describe_settings() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut create_table = conn.new_statement().unwrap();
    create_table
        .set_sql_query(
            "CREATE TEMPORARY TABLE execute_schema_describe_settings(\
             id UInt64, \
             name Nullable(String)\
             ) ENGINE = MergeTree ORDER BY id",
        )
        .unwrap();
    create_table.execute_update().unwrap();

    let expected = Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("name", DataType::Utf8, true),
    ]);

    // These settings change the columns or the rows of `DESCRIBE`, or of the Arrow settings query.
    for name in [
        "describe_compact_output",
        "describe_include_subcolumns",
        "describe_include_virtual_columns",
        "offset",
    ] {
        let option = format!("clickhouse.setting.{name}");
        conn.set_option(option.as_str().into(), "1".into()).unwrap();

        let mut statement = conn.new_statement().unwrap();
        statement
            .set_sql_query("SELECT * FROM execute_schema_describe_settings")
            .unwrap();

        let schema = statement
            .execute_schema()
            .unwrap_or_else(|e| panic!("{name}: {e:?}"));
        assert_eq!(schema, expected, "{name}");

        let schema = conn
            .get_table_schema(None, None, "execute_schema_describe_settings")
            .unwrap_or_else(|e| panic!("{name}: {e:?}"));
        assert_eq!(without_clickhouse_type(&schema), expected, "{name}");

        conn.set_option(option.as_str().into(), "0".into()).unwrap();
    }
}

#[test]
fn does_not_execute_query() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut statement = conn.new_statement().unwrap();
    statement
        .set_sql_query("SELECT throwIf(dummy = 0) AS x FROM system.one")
        .unwrap();

    let schema = statement.execute_schema().unwrap();

    assert_eq!(
        schema,
        Schema::new(vec![Field::new("x", DataType::UInt8, false)])
    );

    // The query fails only when it is executed.
    let err = statement
        .execute()
        .err()
        .expect("expected `execute()` to fail");
    assert_eq!(err.status, Status::Internal);
}

#[test]
fn errors() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut statement = conn.new_statement().unwrap();

    let err = statement.execute_schema().unwrap_err();
    assert_eq!(err.status, Status::InvalidState);

    statement
        .set_option(OptionStatement::TargetTable, "foo".into())
        .unwrap();

    let err = statement.execute_schema().unwrap_err();
    assert_eq!(err.status, Status::InvalidState);

    statement
        .set_sql_query("INSERT INTO foo FORMAT ArrowStream")
        .unwrap();

    let err = statement.execute_schema().unwrap_err();
    assert_eq!(err.status, Status::InvalidState);

    statement
        .set_sql_query("SELECT * FROM execute_schema_does_not_exist")
        .unwrap();

    let err = statement.execute_schema().unwrap_err();
    assert_eq!(err.status, Status::Internal);
    assert!(
        err.message.contains("UNKNOWN_TABLE"),
        "expected UNKNOWN_TABLE, got {err:?}"
    );

    // The error does not contain the SQL query, which can contain credentials.
    statement
        .set_sql_query("SELECT 'execute_schema_secret' AS s, NULL AS x")
        .unwrap();

    let err = statement.execute_schema().unwrap_err();
    assert!(err.message.contains("\"x\""), "{err:?}");
    assert!(!err.message.contains("execute_schema_secret"), "{err:?}");
}

#[test]
fn format_settings() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut statement = conn.new_statement().unwrap();
    statement
        .set_option(
            "clickhouse.setting.output_format_arrow_string_as_string".into(),
            "0".into(),
        )
        .unwrap();
    statement.set_sql_query("SELECT 'foo' AS str").unwrap();

    let schema = statement.execute_schema().unwrap();

    let expected = Schema::new(vec![Field::new("str", DataType::Binary, false)]);
    assert_eq!(schema, expected);

    let reader = statement.execute().unwrap();
    assert_eq!(*reader.schema(), expected);
}

#[test]
fn bound_parameters() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut statement = conn.new_statement().unwrap();
    statement.set_sql_query("SELECT {x:Int32} AS x").unwrap();

    let expected = Schema::new(vec![Field::new("x", DataType::Int32, false)]);

    statement
        .bind(record_batch!(("x", Int32, [1])).unwrap())
        .unwrap();

    let schema = statement.execute_schema().unwrap();
    assert_eq!(schema, expected);

    let params = record_batch!(("x", Int32, [2])).unwrap();
    statement
        .bind_stream(Box::new(RecordBatchIterator::new(
            [Ok(params.clone())],
            params.schema(),
        )))
        .unwrap();

    let schema = statement.execute_schema().unwrap();
    assert_eq!(schema, expected);

    // The parameters stay bound for `execute()`.
    let mut reader = statement.execute().unwrap();
    assert_eq!(
        reader.next().unwrap().unwrap(),
        RecordBatch::try_new(expected.into(), vec![create_array!(Int32, [2])]).unwrap()
    );
}

#[test]
fn bound_stream_error() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut statement = conn.new_statement().unwrap();

    // Without the bound parameter, the query would use this value of the session.
    statement.set_sql_query("SET param_x = 99").unwrap();
    statement.execute_update().unwrap();

    statement.set_sql_query("SELECT {x:Int32} AS x").unwrap();

    let params = record_batch!(("x", Int32, [1])).unwrap();
    statement
        .bind_stream(Box::new(RecordBatchIterator::new(
            [
                Ok(params.clone()),
                Err(arrow_schema::ArrowError::ComputeError(
                    "stream error".into(),
                )),
            ],
            params.schema(),
        )))
        .unwrap();

    let err = statement.execute_schema().unwrap_err();
    assert!(err.message.contains("stream error"), "{err:?}");

    // `execute_schema()` gives the error again, and does not get the schema without the parameters.
    let err = statement.execute_schema().unwrap_err();
    assert!(err.message.contains("stream error"), "{err:?}");

    // `execute()` gives the same error, and does not execute the query.
    let err = statement
        .execute()
        .err()
        .expect("expected `execute()` to fail");
    assert!(err.message.contains("stream error"), "{err:?}");
}

#[test]
fn trailing_semicolon_and_comments() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    for sql in [
        "SELECT 1 AS x;",
        "SELECT 1 AS x ;\n",
        "SELECT 1 AS x -- comment",
        "SELECT 1 AS x # comment",
        "SELECT 1 AS x /* comment */",
        "SELECT 1 AS x -- comment\n;",
    ] {
        let mut statement = conn.new_statement().unwrap();
        statement.set_sql_query(sql).unwrap();

        let schema = statement
            .execute_schema()
            .unwrap_or_else(|e| panic!("{sql:?}: {e:?}"));

        assert_eq!(
            schema,
            Schema::new(vec![Field::new("x", DataType::UInt8, false)]),
            "{sql:?}"
        );
    }
}

/// Check that `execute_schema()` returns the schema of the result set of `execute()`.
fn assert_matches_execute(statement: &mut impl Statement<Option = OptionStatement>) -> Schema {
    let schema = statement.execute_schema().unwrap();

    let reader = statement.execute().unwrap();
    assert_eq!(schema, *reader.schema());

    schema
}

#[test]
fn uuid() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut statement = conn.new_statement().unwrap();
    statement
        .set_sql_query(
            "SELECT generateUUIDv4() AS uuid, \
             [generateUUIDv4()] AS array, \
             toNullable(generateUUIDv4()) AS nullable, \
             map(generateUUIDv4(), 1) AS map",
        )
        .unwrap();

    let uuid = |name: &str, nullable: bool| {
        Field::new(name, DataType::FixedSizeBinary(16), nullable).with_metadata(HashMap::from([
            ("ARROW:extension:name".to_string(), "arrow.uuid".to_string()),
            ("ARROW:extension:metadata".to_string(), String::new()),
        ]))
    };

    let entries = Field::new(
        "entries",
        DataType::Struct(
            vec![
                uuid("key", false),
                Field::new("value", DataType::UInt8, false),
            ]
            .into(),
        ),
        false,
    );

    assert_eq!(
        assert_matches_execute(&mut statement),
        Schema::new(vec![
            uuid("uuid", false),
            Field::new("array", DataType::List(uuid("item", false).into()), false),
            uuid("nullable", true),
            Field::new("map", DataType::Map(entries.into(), false), false),
        ])
    );

    // The setting is new in ClickHouse 26.11.
    let mut has_setting = conn.new_statement().unwrap();
    has_setting
        .set_sql_query(
            "SELECT count() FROM system.settings \
             WHERE name = 'output_format_arrow_uuid_as_fixed_byte_array'",
        )
        .unwrap();
    let count = has_setting.execute().unwrap().next().unwrap().unwrap();
    if count.column(0).as_primitive::<UInt64Type>().value(0) == 0 {
        return;
    }

    statement
        .set_option(
            "clickhouse.setting.output_format_arrow_uuid_as_fixed_byte_array".into(),
            "1".into(),
        )
        .unwrap();
    statement
        .set_sql_query("SELECT generateUUIDv4() AS uuid")
        .unwrap();

    assert_eq!(
        assert_matches_execute(&mut statement),
        Schema::new(vec![Field::new(
            "uuid",
            DataType::FixedSizeBinary(16),
            false
        )])
    );
}

/// Get `(query_id, query)` of each finished query in `system.query_log` that matches `condition`.
fn finished_queries(
    conn: &mut impl Connection,
    condition: &str,
    params: RecordBatch,
) -> Vec<(String, String)> {
    let mut statement = conn.new_statement().unwrap();
    statement
        .set_sql_query("SYSTEM FLUSH LOGS query_log")
        .unwrap();
    statement.execute_update().unwrap();

    statement
        .set_sql_query(format!(
            "SELECT query_id, query FROM system.query_log \
             WHERE type = 'QueryFinish' AND {condition} \
             ORDER BY event_time_microseconds"
        ))
        .unwrap();
    statement.bind(params).unwrap();

    let mut queries = Vec::new();

    for batch in statement.execute().unwrap() {
        let batch = batch.unwrap();
        let query_ids = batch.column(0).as_string::<i32>();
        let sqls = batch.column(1).as_string::<i32>();

        for (query_id, sql) in query_ids.iter().zip(sqls) {
            queries.push((query_id.unwrap().into(), sql.unwrap().into()));
        }
    }

    queries
}

#[test]
fn query_id() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let query_id = format!("adbc_clickhouse_test_query_{}", rand::random::<u64>());
    let describe_query_id = format!("adbc_clickhouse.describe.{query_id}");

    let mut statement = conn.new_statement().unwrap();
    statement
        .set_option(options::QUERY_ID.into(), query_id.as_str().into())
        .unwrap();
    statement.set_sql_query("SELECT 1 AS x").unwrap();
    statement.execute_schema().unwrap();

    let queries = finished_queries(
        &mut conn,
        "query_id IN ({query_id:String}, {describe_query_id:String})",
        record_batch!(
            ("query_id", Utf8, [query_id.as_str()]),
            ("describe_query_id", Utf8, [describe_query_id.as_str()])
        )
        .unwrap(),
    );

    // The query of the Arrow settings, then the `DESCRIBE` query.
    assert_eq!(queries.len(), 2, "{queries:?}");
    assert!(
        queries.iter().all(|(id, _)| *id == describe_query_id),
        "{queries:?}"
    );
    assert_eq!(queries[1].1, "DESCRIBE (SELECT 1 AS x\n)");

    // With an empty query ID, the server generates an ID for each query.
    let alias = format!("x_{}", rand::random::<u64>());
    statement
        .set_option(options::QUERY_ID.into(), "".into())
        .unwrap();
    statement
        .set_sql_query(format!("SELECT 1 AS {alias}"))
        .unwrap();
    statement.execute_schema().unwrap();

    let describe = format!("DESCRIBE (SELECT 1 AS {alias}\n)");
    let queries = finished_queries(
        &mut conn,
        "query = {query:String}",
        record_batch!(("query", Utf8, [describe.as_str()])).unwrap(),
    );

    assert_eq!(queries.len(), 1, "{queries:?}");
    assert!(
        !queries[0].0.is_empty() && !queries[0].0.starts_with("adbc_clickhouse.describe."),
        "{queries:?}"
    );
}

#[test]
fn explicit_format() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    for sql in [
        "SELECT 1 AS x FORMAT ArrowStream",
        "SELECT 1 AS x\nformat arrowstream ;",
    ] {
        let mut statement = conn.new_statement().unwrap();
        statement.set_sql_query(sql).unwrap();

        assert_eq!(
            assert_matches_execute(&mut statement),
            Schema::new(vec![Field::new("x", DataType::UInt8, false)]),
            "{sql:?}"
        );
    }
}
