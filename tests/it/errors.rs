use crate::test_database;
use adbc_core::error::{Error, Status};
use adbc_core::{Connection, Database, Statement};

fn execute(conn: &mut impl Connection, sql: &str) -> Result<(), Error> {
    let mut statement = conn.new_statement()?;
    statement.set_sql_query(sql)?;
    let reader = statement.execute()?;

    for batch in reader {
        batch?;
    }

    Ok(())
}

#[test]
fn exception_mid_stream() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut statement = conn.new_statement().unwrap();
    statement
        .set_sql_query(
            "SELECT number, throwIf(number = 3000000, 'mid-stream failure') \
             FROM numbers(10000000) SETTINGS max_block_size = 65536",
        )
        .unwrap();

    let mut reader = statement.execute().unwrap();
    let mut rows = 0;

    let err = loop {
        match reader.next() {
            Some(Ok(batch)) => rows += batch.num_rows(),
            Some(Err(e)) => break Error::from(e),
            None => panic!("expected an error after {rows} rows"),
        }
    };

    assert!(rows > 0, "the exception should come after some data");
    assert!(
        reader.next().is_none(),
        "the reader must be fused after an error"
    );

    assert_eq!(err.status, Status::Internal);
    // Through the FFI, the Arrow C stream adds a "C Data interface error: " prefix.
    assert!(
        err.message
            .contains("External error: bad response: Code: 395. DB::Exception: mid-stream failure")
            && err
                .message
                .contains("(FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)"),
        "{:?}",
        err.message
    );

    // The connection is still usable.
    execute(&mut conn, "SELECT 1").unwrap();
}
