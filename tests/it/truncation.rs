//! A response cut off by a closed connection must fail, never look like a shorter result.
use crate::{test_driver, test_url};
use adbc_core::options::OptionDatabase;
use adbc_core::{Connection, Database, Driver, Statement};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::thread;

/// Proxies one connection to the local ClickHouse and closes it after the response headers
/// and the first `chunks` chunks of its chunked body. ClickHouse sends each Arrow IPC message
/// in a chunk of its own, so the cut is at a message boundary.
fn cutting_proxy(chunks: usize, strip_chunked: bool) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let upstream = url::Url::parse(&test_url()).unwrap();
    let upstream = upstream.socket_addrs(|| Some(8123)).unwrap();

    thread::spawn(move || {
        let (client, _) = listener.accept().unwrap();
        let upstream = TcpStream::connect(upstream.as_slice()).unwrap();

        let (mut from_client, mut to_upstream) =
            (client.try_clone().unwrap(), upstream.try_clone().unwrap());
        thread::spawn(move || {
            let _ = std::io::copy(&mut from_client, &mut to_upstream);
        });

        let mut response = BufReader::new(upstream);
        let mut client = client;
        let mut line = String::new();

        // Headers
        loop {
            line.clear();
            response.read_line(&mut line).unwrap();
            if strip_chunked {
                let lower = line.to_ascii_lowercase();
                if lower.starts_with("transfer-encoding:") || lower.starts_with("connection:") {
                    continue;
                }
                if line == "\r\n" {
                    client.write_all(b"Connection: close\r\n").unwrap();
                }
            }
            client.write_all(line.as_bytes()).unwrap();
            if line == "\r\n" {
                break;
            }
        }

        for _ in 0..chunks {
            line.clear();
            response.read_line(&mut line).unwrap();
            let size = usize::from_str_radix(line.trim_end(), 16).unwrap();
            let mut chunk = vec![0; size + 2];
            response.read_exact(&mut chunk).unwrap();
            if strip_chunked {
                client.write_all(&chunk[..size]).unwrap();
            } else {
                client.write_all(line.as_bytes()).unwrap();
                client.write_all(&chunk).unwrap();
            }
        }

        let _ = client.shutdown(Shutdown::Both);
    });

    url
}

#[test]
fn closed_connection_at_message_boundary() {
    for chunks in [1, 2] {
        let error = query_through_cut(chunks, false);
        assert!(
            error.contains("network error"),
            "cut after {chunks} chunks: unexpected error {error:?}"
        );
    }
}

#[test]
fn close_delimited_response_missing_arrow_end_marker() {
    for chunks in [1, 2] {
        let error = query_through_cut(chunks, true);
        assert!(
            error.contains("Missing end-of-stream marker"),
            "cut after {chunks} chunks: unexpected error {error:?}"
        );
    }
}

fn query_through_cut(chunks: usize, strip_chunked: bool) -> String {
    const ROWS: usize = 1_000_000;

    let mut options = vec![(
        OptionDatabase::Uri,
        cutting_proxy(chunks, strip_chunked).into(),
    )];
    if strip_chunked {
        options.push((
            "clickhouse.setting.enable_http_compression".into(),
            "0".into(),
        ));
    }
    let db = test_driver().new_database_with_opts(options).unwrap();
    let mut conn = db.new_connection().unwrap();
    let mut statement = conn.new_statement().unwrap();
    statement
        .set_sql_query(format!(
            "SELECT number FROM numbers({ROWS}) SETTINGS max_block_size = 10000"
        ))
        .unwrap();

    let mut rows = 0;
    let mut error = None;

    match statement.execute() {
        Ok(reader) => {
            for batch in reader {
                match batch {
                    Ok(batch) => rows += batch.num_rows(),
                    Err(e) => {
                        error = Some(e.to_string());
                        break;
                    }
                }
            }
        }
        Err(e) => error = Some(e.message),
    }

    error.unwrap_or_else(|| {
        panic!("cut after {chunks} chunks: got {rows} of {ROWS} rows and no error")
    })
}

#[test]
fn zero_row_result_keeps_its_schema() {
    let mut conn = crate::test_database().new_connection().unwrap();
    let mut statement = conn.new_statement().unwrap();
    statement
        .set_sql_query("SELECT number FROM numbers(0)")
        .unwrap();
    let reader = statement.execute().unwrap();
    assert_eq!(
        reader.schema().field(0).data_type(),
        &arrow_schema::DataType::UInt64
    );
    for batch in reader {
        assert_eq!(batch.unwrap().num_rows(), 0);
    }
}
