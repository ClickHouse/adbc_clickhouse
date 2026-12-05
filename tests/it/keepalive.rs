use crate::test_driver;
use adbc_core::options::OptionDatabase;
use adbc_core::{Connection, Database, Driver, Statement};
use socket2::Socket;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::os::fd::{FromRawFd, OwnedFd};
use std::sync::mpsc;
use std::time::Duration;

#[test]
fn driver_socket_has_keepalive() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (send_peer, recv_peer) = mpsc::channel();
    let (finished, wait) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, peer) = listener.accept().unwrap();
        let mut request = [0; 4096];
        assert_ne!(socket.read(&mut request).unwrap(), 0);
        send_peer.send(peer).unwrap();
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .unwrap();
        wait.recv().unwrap();
    });

    let db = test_driver()
        .new_database_with_opts([(OptionDatabase::Uri, format!("http://{addr}/").into())])
        .unwrap();
    let mut conn = db.new_connection().unwrap();
    let mut statement = conn.new_statement().unwrap();
    statement.set_sql_query("SELECT 1").unwrap();
    assert!(statement.execute().unwrap().next().is_none());
    let peer = recv_peer.recv().unwrap();

    let client = std::fs::read_dir("/dev/fd")
        .unwrap()
        .filter_map(|entry| {
            let fd = entry.ok()?.file_name().to_str()?.parse::<i32>().ok()?;
            // SAFETY: fcntl duplicates an open descriptor or returns an error.
            let copy = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
            if copy < 0 {
                return None;
            }
            // SAFETY: copy is newly owned by this thread.
            let socket = Socket::from(unsafe { OwnedFd::from_raw_fd(copy) });
            (socket.local_addr().ok()?.as_socket() == Some(peer)
                && socket.peer_addr().ok()?.as_socket() == Some(addr))
            .then_some(socket)
        })
        .next()
        .expect("driver socket missing");
    assert!(client.keepalive().unwrap());
    assert_eq!(
        client.tcp_keepalive_time().unwrap(),
        Duration::from_secs(60)
    );
    finished.send(()).unwrap();
    server.join().unwrap();
}
