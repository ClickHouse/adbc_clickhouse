use crate::test_driver;
use adbc_core::options::OptionDatabase;
use adbc_core::{Connection, Database, Driver, Statement};
use arrow_array::record_batch;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::time::Duration;

#[test]
fn select_and_insert_http_compression() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        for (query, response) in [
            (
                "SELECT missing",
                "HTTP/1.1 404 Not Found\r\nX-ClickHouse-Exception-Code: 47\r\n",
            ),
            ("SELECT 42", "HTTP/1.1 200 OK\r\n"),
            ("INSERT", "HTTP/1.1 200 OK\r\n"),
        ] {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = BufReader::new(socket);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            let target = line.split_ascii_whitespace().nth(1).unwrap().to_owned();
            let mut size = None;
            let mut chunked = false;
            loop {
                line.clear();
                assert_ne!(request.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                if name.eq_ignore_ascii_case("content-length") {
                    size = Some(value.trim().parse::<usize>().unwrap());
                }
                if name.eq_ignore_ascii_case("transfer-encoding") {
                    chunked = value.trim() == "chunked";
                }
                if query != "INSERT" {
                    assert!(!name.eq_ignore_ascii_case("accept-encoding"), "{line}");
                }
            }
            if query == "INSERT" {
                let url = url::Url::parse(&format!("http://{addr}{target}")).unwrap();
                assert!(
                    url.query_pairs()
                        .any(|(name, value)| name == "decompress" && value == "1")
                );
                assert!(chunked);
                loop {
                    line.clear();
                    request.read_line(&mut line).unwrap();
                    let chunk = u64::from_str_radix(line.trim(), 16).unwrap();
                    let copied =
                        std::io::copy(&mut request.by_ref().take(chunk + 2), &mut std::io::sink())
                            .unwrap();
                    assert_eq!(copied, chunk + 2);
                    if chunk == 0 {
                        break;
                    }
                }
            } else {
                let mut body = vec![0; size.unwrap()];
                request.read_exact(&mut body).unwrap();
                assert_eq!(std::str::from_utf8(&body).unwrap().trim(), query);
            }
            write!(
                request.get_mut(),
                "{response}Connection: close\r\nContent-Length: 0\r\n\r\n"
            )
            .unwrap();
        }
    });

    let db = test_driver()
        .new_database_with_opts([(OptionDatabase::Uri, format!("http://{addr}/").into())])
        .unwrap();
    let mut conn = db.new_connection().unwrap();
    let mut statement = conn.new_statement().unwrap();
    statement.set_sql_query("SELECT missing").unwrap();
    assert!(statement.execute().is_err());
    statement.set_sql_query("SELECT 42").unwrap();
    assert!(statement.execute().unwrap().next().is_none());
    statement
        .set_sql_query("INSERT INTO t FORMAT ArrowStream")
        .unwrap();
    statement
        .bind(record_batch!(("n", UInt64, [1])).unwrap())
        .unwrap();
    statement.execute_update().unwrap();
    server.join().unwrap();
}
