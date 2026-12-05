use crate::test_driver;
use adbc_core::error::Status;
use adbc_core::options::OptionDatabase;
use adbc_core::{Connection, Database, Driver, Statement};
use arrow_array::record_batch;
use arrow_ipc::writer::StreamWriter;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc;
use std::time::{Duration, Instant};

fn read_request(socket: &mut BufReader<TcpStream>) -> Option<Vec<u8>> {
    let mut line = String::new();
    if socket.read_line(&mut line).unwrap() == 0 {
        return None;
    }
    let mut content_length = None;
    loop {
        line.clear();
        assert_ne!(socket.read_line(&mut line).unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        if name.eq_ignore_ascii_case("content-length") {
            content_length = Some(value.trim().parse().unwrap());
        }
    }
    let mut body = vec![0; content_length.unwrap()];
    socket.read_exact(&mut body).unwrap();
    Some(body)
}

#[test]
fn drop_interrupts_stalled_drain_and_probe_has_a_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (probe_seen, wait_probe) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let batch = record_batch!(("n", UInt64, [1])).unwrap();
        let mut ipc = Vec::new();
        StreamWriter::try_new(&mut ipc, &batch.schema())
            .unwrap()
            .write(&batch)
            .unwrap();

        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut socket = BufReader::new(socket);
        assert_eq!(read_request(&mut socket).unwrap(), b"SELECT 1");
        write!(
            socket.get_mut(),
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n",
            ipc.len()
        )
        .unwrap();
        socket.get_mut().write_all(&ipc).unwrap();
        socket.get_mut().write_all(b"\r\n").unwrap();
        assert!(read_request(&mut socket).is_none());

        let (probe, _) = listener.accept().unwrap();
        probe
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut probe = BufReader::new(probe);
        let mut attempts = 0;
        while let Some(query) = read_request(&mut probe) {
            assert_eq!(query, b"SELECT 1");
            if attempts == 0 {
                probe_seen.send(Instant::now()).unwrap();
            }
            attempts += 1;
            probe.get_mut().write_all(
                b"HTTP/1.1 500 Internal Server Error\r\nX-ClickHouse-Exception-Code: 373\r\nContent-Length: 0\r\n\r\n",
            ).unwrap();
        }
        assert!(attempts > 1);
    });

    let db = test_driver()
        .new_database_with_opts([(OptionDatabase::Uri, format!("http://{addr}/").into())])
        .unwrap();
    let mut conn = db.new_connection().unwrap();
    let mut first = conn.new_statement().unwrap();
    first.set_sql_query("SELECT 1").unwrap();
    let reader = first.execute().unwrap();

    let mut second = conn.new_statement().unwrap();
    second.set_sql_query("SELECT 2").unwrap();
    let (request_started, wait_start) = mpsc::channel();
    let (request_done, wait_request) = mpsc::channel();
    let request = std::thread::spawn(move || {
        request_started.send(()).unwrap();
        let result = second.execute_update();
        request_done.send((result, Instant::now())).unwrap();
    });
    wait_start.recv().unwrap();
    std::thread::sleep(Duration::from_millis(50));

    let (reader_dropped, wait_drop) = mpsc::channel();
    let dropper = std::thread::spawn(move || {
        drop(reader);
        reader_dropped.send(()).unwrap();
    });
    wait_drop.recv_timeout(Duration::from_secs(1)).unwrap();
    let first_probe = wait_probe.recv_timeout(Duration::from_secs(1)).unwrap();
    let (result, completed) = wait_request.recv_timeout(Duration::from_secs(4)).unwrap();
    let elapsed = completed.duration_since(first_probe);
    assert!(elapsed >= Duration::from_millis(1900), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(4), "{elapsed:?}");
    let error = result.unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert!(error.message.contains("within 2 seconds"));
    request.join().unwrap();
    dropper.join().unwrap();
    drop((first, conn, db));
    server.join().unwrap();
}

#[cfg(not(feature = "ffi"))]
#[test]
fn reader_drop_recovers_after_nested_runtime_panic() {
    let mut conn = crate::test_database().new_connection().unwrap();
    let mut statement = conn.new_statement().unwrap();
    statement
        .set_sql_query("SELECT number FROM numbers(5000000)")
        .unwrap();
    let mut reader = statement.execute().unwrap();
    assert!(reader.next().unwrap().is_ok());

    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime.block_on(async { reader.next() });
    }));
    assert!(result.is_err());
    drop(reader);
    statement.set_sql_query("SELECT 1").unwrap();
    assert_eq!(
        statement
            .execute()
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .num_rows(),
        1
    );
}
