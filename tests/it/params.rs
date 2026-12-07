use crate::test_database;
use adbc_core::error::Status;
use adbc_core::options::OptionStatement;
use adbc_core::{Connection, Database, Optionable, Statement};
use arrow_array::{FixedSizeBinaryArray, RecordBatch, create_array};
use arrow_schema::{DataType, Field, Schema};
use std::sync::Arc;
use uuid::Uuid;

#[test]
fn binary_strings_round_trip() {
    let params_schema = Arc::new(Schema::new(vec![
        Field::new("field_uuid", DataType::FixedSizeBinary(16), false)
            // `.with_extension_type(arrow_schema::extensions::Uuid)`
            // deletes the `ARROW:extension:metadata` key so equality wouldn't work.
            .with_metadata(
                [
                    ("ARROW:extension:name".to_string(), "arrow.uuid".to_string()),
                    ("ARROW:extension:metadata".to_string(), "".to_string()),
                ]
                .into(),
            ),
        Field::new("field_binary", DataType::Binary, false),
        Field::new(
            "field_fixed_size_binary",
            DataType::FixedSizeBinary(64),
            false,
        ),
    ]));

    let params = RecordBatch::try_new(
        params_schema,
        vec![
            Arc::new(
                FixedSizeBinaryArray::try_from_iter(
                    ["1ad437ba-9298-44b0-9f80-774f0515efb4"
                        .parse::<Uuid>()
                        .unwrap()
                        .into_bytes()]
                    .into_iter(),
                )
                .unwrap(),
            ),
            create_array!(Binary, [b"Lorem ipsum dolor sit emet"]),
            Arc::new(FixedSizeBinaryArray::try_from_iter([[0xFF; 64]].into_iter()).unwrap()),
        ],
    )
    .unwrap();

    let db = test_database();
    let mut conn = db.new_connection().unwrap();
    let mut statement = conn.new_statement().unwrap();

    statement
        .set_sql_query(
            "SELECT
            {field_uuid:UUID} AS field_uuid,
            {field_binary:String} AS field_binary,
            {field_fixed_size_binary:FixedString(64)} AS field_fixed_size_binary",
        )
        .unwrap();

    statement
        // Otherwise binary gets returned as `String`
        // since ClickHouse doesn't have a separate binary type
        .set_option(
            OptionStatement::Other("adbc.statement.output_string_as_string".into()),
            "true".into(),
        )
        .unwrap();

    let got = statement
        .bind(params)
        .unwrap()
        .execute()
        .unwrap()
        .unwrap()
        .into_reader()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].num_rows(), 1);
}

#[test]
fn bind_by_name_option() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();
    let mut statement = conn.new_statement().unwrap();

    // The driver binds record-batch fields by name (see bind_scalar), so
    // "true" is accepted as a no-op.
    statement
        .set_option(
            OptionStatement::Other("adbc.statement.bind_by_name".into()),
            "true".into(),
        )
        .unwrap();

    // Binding by position is not supported.
    assert_eq!(
        statement
            .set_option(
                OptionStatement::Other("adbc.statement.bind_by_name".into()),
                "false".into(),
            )
            .unwrap_err()
            .status,
        Status::NotImplemented,
        "binding by position is not supported"
    );
}
