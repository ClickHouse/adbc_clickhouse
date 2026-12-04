use crate::test_database;
use adbc_core::error::Status;
use adbc_core::options::OptionStatement;
use adbc_core::{Connection, Database, Optionable, Statement};
use arrow_array::{
    RecordBatch, RecordBatchIterator, RecordBatchReader, create_array, record_batch,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use std::collections::HashMap;

/// `execute_schema()` adds `CLICKHOUSE:type` metadata to each field, `execute()` does not.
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

    assert_eq!(without_clickhouse_type(&schema), expected);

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
        without_clickhouse_type(&schema),
        Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("decimal32", DataType::Decimal128(9, 4), false),
            Field::new("decimal64", DataType::Decimal128(18, 8), false),
        ])
    );

    assert_eq!(
        schema,
        conn.get_table_schema(None, None, "execute_schema_temporary_table")
            .unwrap()
    );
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
        without_clickhouse_type(&schema),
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
    assert_eq!(without_clickhouse_type(&schema), expected);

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
    assert_eq!(without_clickhouse_type(&schema), expected);

    let params = record_batch!(("x", Int32, [2])).unwrap();
    statement
        .bind_stream(Box::new(RecordBatchIterator::new(
            [Ok(params.clone())],
            params.schema(),
        )))
        .unwrap();

    let schema = statement.execute_schema().unwrap();
    assert_eq!(without_clickhouse_type(&schema), expected);

    // The parameters stay bound for `execute()`.
    let mut reader = statement.execute().unwrap();
    assert_eq!(
        reader.next().unwrap().unwrap(),
        RecordBatch::try_new(expected.into(), vec![create_array!(Int32, [2])]).unwrap()
    );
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
            without_clickhouse_type(&schema),
            Schema::new(vec![Field::new("x", DataType::UInt8, false)]),
            "{sql:?}"
        );
    }
}

/// Check that `execute_schema()` returns the schema of the result set of `execute()`.
fn assert_matches_execute(statement: &mut impl Statement<Option = OptionStatement>) -> Schema {
    let schema = without_clickhouse_type(&statement.execute_schema().unwrap());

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
