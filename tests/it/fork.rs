fn main() {
    #[cfg(all(unix, not(miri)))]
    unix::run();
}

#[cfg(all(unix, not(miri)))]
mod unix {
    use adbc_clickhouse::{ClickhouseDatabase, ClickhouseDriver, options};
    use adbc_core::error::Status;
    use adbc_core::options::OptionDatabase;
    use adbc_core::{Connection, Database, Driver, Optionable, Statement};
    use std::io::{Read, Write};
    use std::os::unix::net::UnixStream;
    use std::time::{Duration, Instant};

    fn database() -> ClickhouseDatabase {
        ClickhouseDriver::init_current_thread()
            .new_database_with_opts([(
                OptionDatabase::Uri,
                std::env::var("ADBC_CLICKHOUSE_TEST_URL")
                    .unwrap_or_else(|_| "http://localhost:8123/".into())
                    .into(),
            )])
            .unwrap()
    }

    fn run_child(child: impl FnOnce()) {
        // SAFETY: The child runs the fork scenario and then exits without resuming the test harness.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "{}", std::io::Error::last_os_error());
        if pid == 0 {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(child));
            std::process::exit(i32::from(outcome.is_err()));
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut status = 0;
        loop {
            // SAFETY: pid is our child and status is writable.
            let result = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
            if result == pid {
                assert!(libc::WIFEXITED(status), "child status {status}");
                assert_eq!(libc::WEXITSTATUS(status), 0);
                return;
            }
            assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
            if Instant::now() >= deadline {
                // SAFETY: The child has not been reaped, so pid still refers to it.
                unsafe {
                    libc::kill(pid, libc::SIGKILL);
                    libc::waitpid(pid, &mut status, 0);
                }
                panic!("forked child timed out");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn forked_connections_have_distinct_ids() {
        let db = database();
        let _parent = db.new_connection().unwrap();
        let child_ids = || {
            let (mut from_child, mut to_parent) = UnixStream::pair().unwrap();
            run_child(|| {
                let mut conn = db.new_connection().unwrap();
                let stmt = conn.new_statement().unwrap();
                let session = conn.get_option_string(options::SESSION_ID.into()).unwrap();
                let query = stmt.get_option_string(options::QUERY_ID.into()).unwrap();
                writeln!(to_parent, "{session} {query}").unwrap();
            });
            drop(to_parent);
            let mut line = String::new();
            from_child.read_to_string(&mut line).unwrap();
            let (session, query) = line.trim().split_once(' ').unwrap();
            (session.to_owned(), query.to_owned())
        };
        let (session_a, query_a) = child_ids();
        let (session_b, query_b) = child_ids();
        assert_ne!(session_a, session_b);
        assert_ne!(query_a, query_b);
    }

    fn inherited_connection_and_reader_reject_child_and_drop_safely() {
        let db = database();
        let mut conn = db.new_connection().unwrap();
        let mut stmt = conn.new_statement().unwrap();
        stmt.set_sql_query("SELECT number FROM numbers(5000000)")
            .unwrap();
        let mut reader = stmt.execute().unwrap();
        let verify_child = || {
            let statement_error = stmt.execute().err();
            let connection_error = conn.get_table_schema(None, None, "missing").err();
            let reader_error = reader.next().unwrap().unwrap_err();
            assert_eq!(statement_error.unwrap().status, Status::InvalidState);
            assert_eq!(connection_error.unwrap().status, Status::InvalidState);
            assert!(reader_error.to_string().contains("another process"));
        };
        run_child(verify_child);
        assert!(reader.next().unwrap().is_ok());
        // Move the inherited handles into the child closure so their destructors run there.
        run_child(move || drop((reader, stmt, conn)));
    }

    pub(super) fn run() {
        let args: Vec<_> = std::env::args().skip(1).collect();
        if args.iter().any(|arg| arg == "--list") {
            return;
        }
        let filters: Vec<_> = args.iter().filter(|arg| !arg.starts_with('-')).collect();
        let scenarios: [(&str, fn()); 2] = [
            (
                "forked_connections_have_distinct_ids",
                forked_connections_have_distinct_ids,
            ),
            (
                "inherited_connection_and_reader_reject_child_and_drop_safely",
                inherited_connection_and_reader_reject_child_and_drop_safely,
            ),
        ];
        for (name, scenario) in scenarios {
            if filters.is_empty() || filters.iter().any(|filter| name.contains(filter.as_str())) {
                scenario();
                println!("{name} passed");
            }
        }
    }
}
