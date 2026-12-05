//! A single thread must be able to run a new statement on a connection while an earlier result
//! is still unread, and consume the results in any order.
use crate::test_database;
use adbc_clickhouse::options;
use adbc_core::{Connection, Database, Optionable, Statement};
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{RecordBatchIterator, RecordBatchReader, record_batch};
use arrow_schema::DataType;
use std::time::{Duration, Instant};

// Large enough that the server is still sending it when the next request goes out.
const ROWS: u64 = 5_000_000;

fn big_select() -> String {
    format!("SELECT number FROM numbers({ROWS})")
}

fn sum_numbers(
    reader: impl Iterator<Item = Result<arrow_array::RecordBatch, arrow_schema::ArrowError>>,
) -> (u64, u64) {
    reader.fold((0, 0), |(rows, sum), batch| {
        let batch = batch.unwrap();
        let column = batch.column(0).as_primitive::<UInt64Type>();
        (
            rows + batch.num_rows() as u64,
            sum + column.values().iter().sum::<u64>(),
        )
    })
}

fn expected() -> (u64, u64) {
    (ROWS, ROWS * (ROWS - 1) / 2)
}

#[test]
fn schema_only_then_execute_update() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut a = conn.new_statement().unwrap();
    a.set_sql_query(big_select()).unwrap();
    let reader_a = a.execute().unwrap();
    assert_eq!(reader_a.schema().fields().len(), 1);

    let mut b = conn.new_statement().unwrap();
    b.set_sql_query("CREATE TEMPORARY TABLE overlap_b(id Int32) ENGINE = Memory")
        .unwrap();
    b.execute_update().unwrap();

    assert_eq!(sum_numbers(reader_a), expected());
}

#[test]
fn consume_in_reverse_order() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut a = conn.new_statement().unwrap();
    a.set_sql_query(big_select()).unwrap();
    let reader_a = a.execute().unwrap();

    let mut b = conn.new_statement().unwrap();
    b.set_sql_query(big_select()).unwrap();
    let reader_b = b.execute().unwrap();

    assert_eq!(sum_numbers(reader_b), expected());
    assert_eq!(sum_numbers(reader_a), expected());
}

/// The final `type` of a query in `system.query_log`.
fn query_log_type(conn: &mut impl Connection, query_id: &str) -> String {
    let mut flush = conn.new_statement().unwrap();
    flush.set_sql_query("SYSTEM FLUSH LOGS query_log").unwrap();
    flush.execute_update().unwrap();

    let mut log = conn.new_statement().unwrap();
    log.set_sql_query(
        "SELECT toString(type) AS type FROM system.query_log \
         WHERE query_id = {query_id:String} AND type != 'QueryStart'",
    )
    .unwrap();
    log.bind(record_batch!(("query_id", Utf8, [query_id])).unwrap())
        .unwrap();

    let batch = log.execute().unwrap().next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    batch.column(0).as_string::<i32>().value(0).into()
}

#[test]
fn drop_reader_with_short_rest() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();
    let query_id = format!("adbc_clickhouse_test_drop_short_{}", rand::random::<u64>());
    conn.set_option(
        "clickhouse.setting.log_comment".into(),
        query_id.clone().into(),
    )
    .unwrap();

    let mut a = conn.new_statement().unwrap();
    a.set_option(options::QUERY_ID.into(), query_id.clone().into())
        .unwrap();
    a.set_sql_query(
        "SELECT number, sleepEachRow(0.002) FROM numbers(5) SETTINGS max_block_size = 1",
    )
    .unwrap();
    let mut reader_a = a.execute().unwrap();
    reader_a.next().unwrap().unwrap();
    drop(reader_a);

    let mut b = conn.new_statement().unwrap();
    b.set_sql_query(big_select()).unwrap();
    assert_eq!(sum_numbers(b.execute().unwrap()), expected());

    let query_type = query_log_type(&mut conn, &query_id);
    let mut log = conn.new_statement().unwrap();
    log.set_sql_query(
        "SELECT count() FROM system.query_log \
         WHERE log_comment = {comment:String} AND startsWith(query_id, 'probe_')",
    )
    .unwrap();
    log.bind(record_batch!(("comment", Utf8, [query_id.as_str()])).unwrap())
        .unwrap();
    assert_eq!(sum_numbers(log.execute().unwrap()), (1, 0));
    // The rest was read, keeping the connection.
    assert_eq!(query_type, "QueryFinish");
}

#[test]
fn drop_reader_of_endless_result() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();
    let mut observer = db.new_connection().unwrap();
    let query_id = format!(
        "adbc_clickhouse_test_drop_endless_{}",
        rand::random::<u64>()
    );

    let mut a = conn.new_statement().unwrap();
    a.set_option(options::QUERY_ID.into(), query_id.clone().into())
        .unwrap();
    a.set_sql_query("SELECT number FROM system.numbers")
        .unwrap();
    let mut reader_a = a.execute().unwrap();
    reader_a.next().unwrap().unwrap();
    let mut processes = observer.new_statement().unwrap();
    processes
        .set_sql_query("SELECT count() FROM system.processes WHERE query_id = {id:String}")
        .unwrap();
    let mut running = || {
        processes
            .bind(record_batch!(("id", Utf8, [query_id.as_str()])).unwrap())
            .unwrap();
        sum_numbers(processes.execute().unwrap()).1 != 0
    };
    assert!(running());

    let start = Instant::now();
    drop(reader_a);
    while running() {
        assert!(start.elapsed() < Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn drop_reader_of_slow_result() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();
    let query_id = format!("adbc_clickhouse_test_drop_slow_{}", rand::random::<u64>());

    // One small row every 100 ms for 5 s: the 1 MiB that a dropped reader may read never comes.
    let mut a = conn.new_statement().unwrap();
    a.set_option(options::QUERY_ID.into(), query_id.clone().into())
        .unwrap();
    a.set_sql_query(
        "SELECT number, sleepEachRow(0.1) FROM numbers(50) SETTINGS max_block_size = 1",
    )
    .unwrap();
    let mut reader_a = a.execute().unwrap();
    reader_a.next().unwrap().unwrap();

    let start = Instant::now();
    drop(reader_a);
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "{:?}",
        start.elapsed()
    );

    let mut b = conn.new_statement().unwrap();
    b.set_sql_query(big_select()).unwrap();
    assert_eq!(sum_numbers(b.execute().unwrap()), expected());

    // Closing the connection cancelled the query.
    assert_ne!(query_log_type(&mut conn, &query_id), "QueryFinish");
}

#[test]
fn temporary_table_survives_drain() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut a = conn.new_statement().unwrap();
    a.set_sql_query(big_select()).unwrap();
    let reader_a = a.execute().unwrap();

    let mut create = conn.new_statement().unwrap();
    create
        .set_sql_query("CREATE TEMPORARY TABLE overlap_tmp(n UInt64) ENGINE = Memory")
        .unwrap();
    create.execute_update().unwrap();

    let reader_b = a.execute().unwrap();
    let mut insert = conn.new_statement().unwrap();
    insert
        .set_sql_query("INSERT INTO overlap_tmp FORMAT ArrowStream")
        .unwrap();
    let batch = record_batch!(("n", UInt64, (0..10).collect::<Vec<u64>>())).unwrap();
    let schema = batch.schema();
    insert
        .bind_stream(Box::new(RecordBatchIterator::new([Ok(batch)], schema)))
        .unwrap();
    insert.execute_update().unwrap();

    let reader_c = a.execute().unwrap();
    let schema = conn.get_table_schema(None, None, "overlap_tmp").unwrap();
    assert_eq!(schema.field(0).name(), "n");
    assert_eq!(schema.field(0).data_type(), &DataType::UInt64);

    let mut select = conn.new_statement().unwrap();
    select
        .set_sql_query("SELECT n FROM overlap_tmp ORDER BY n")
        .unwrap();
    assert_eq!(sum_numbers(select.execute().unwrap()), (10, 45));

    assert_eq!(sum_numbers(reader_a), expected());
    assert_eq!(sum_numbers(reader_b), expected());
    assert_eq!(sum_numbers(reader_c), expected());
}

#[test]
fn reader_on_another_thread() {
    let db = test_database();
    let mut conn = db.new_connection().unwrap();

    let mut a = conn.new_statement().unwrap();
    a.set_sql_query(big_select()).unwrap();
    let reader_a = a.execute().unwrap();

    let thread = std::thread::spawn(move || sum_numbers(reader_a));

    // Each query drains whatever the other thread has not read yet.
    for _ in 0..5 {
        let mut b = conn.new_statement().unwrap();
        b.set_sql_query("SELECT number FROM numbers(1000)").unwrap();
        assert_eq!(sum_numbers(b.execute().unwrap()), (1000, 499_500));
    }

    assert_eq!(thread.join().unwrap(), expected());
}
