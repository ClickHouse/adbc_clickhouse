use crate::{AugmentedClient, ProcessOwned, Result, TokioContext, options, random_id};
use adbc_core::error::{Error, Status};
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_schema::{ArrowError, Schema, SchemaRef};
use clickhouse::Client;
use clickhouse::error::Error as ChError;
use clickhouse::query::BytesCursor;
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

const DRAIN_LIMIT: usize = 1 << 30;
const DROP_DRAIN_LIMIT: usize = 1 << 20;
const DROP_DRAIN_TIME: Duration = Duration::from_millis(25);
const SESSION_RELEASE_TIMEOUT: Duration = Duration::from_secs(2);

struct SharedBody {
    body: Mutex<ResultBody>,
    dropped: Notify,
}

impl SharedBody {
    fn lock(&self) -> MutexGuard<'_, ResultBody> {
        self.body
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[derive(Clone, Default)]
pub(crate) struct ResultSlot(Arc<Mutex<Option<ActiveResult>>>);

pub(crate) struct ActiveResult {
    body: Arc<ProcessOwned<SharedBody>>,
    client: AugmentedClient,
}

impl ResultSlot {
    pub(crate) fn prepare(
        &self,
        tokio: &TokioContext,
    ) -> Result<MutexGuard<'_, Option<ActiveResult>>> {
        tokio.check_process()?;
        self.prepare_with_limit(tokio, DRAIN_LIMIT)
    }

    fn prepare_with_limit(
        &self,
        tokio: &TokioContext,
        limit: usize,
    ) -> Result<MutexGuard<'_, Option<ActiveResult>>> {
        let mut active = match self.0.try_lock() {
            Ok(active) => active,
            Err(TryLockError::Poisoned(error)) => error.into_inner(),
            Err(TryLockError::WouldBlock) => {
                return Err(Error::with_message_and_status(
                    "another request is running on this ClickHouse connection",
                    Status::InvalidState,
                ));
            }
        };
        if let Some(result) = active.as_ref() {
            let mut body = result.body.lock();
            if !tokio.block_on(body.drain(limit, &result.body.dropped)) {
                return Err(Error::with_message_and_status(
                    "more than 1 GiB of the previous query result is unread; read or drop it before running another query",
                    Status::InvalidState,
                ));
            }
            let abandoned = body.abandoned;
            drop(body);
            if abandoned {
                wait_for_session(tokio, &result.client)?;
            }
        }
        *active = None;
        Ok(active)
    }
}

fn wait_for_session(tokio: &TokioContext, client: &Client) -> Result<()> {
    let deadline = Instant::now() + SESSION_RELEASE_TIMEOUT;
    let mut backoff = Duration::from_millis(1);
    while Instant::now() < deadline {
        let result = tokio.block_on(
            client
                .query_raw("SELECT 1")
                .with_setting(options::as_setting::QUERY_ID, random_id("probe"))
                .execute(),
        );
        if !matches!(result, Err(ChError::BadResponse(ref msg)) if msg == "Code: 373" || msg.starts_with("Code: 373."))
        {
            return Ok(());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        std::thread::sleep(backoff.min(remaining));
        backoff = (backoff * 2).min(Duration::from_millis(50));
    }
    Err(Error::with_message_and_status(
        "ClickHouse did not release the session within 2 seconds after the previous result was closed",
        Status::InvalidState,
    ))
}

fn drive_until<F: Future>(tokio: &TokioContext, deadline: Instant, future: F) -> Option<F::Output> {
    // An application-supplied Tokio runtime may have no timer driver.
    let mut future = pin!(future);
    while Instant::now() < deadline {
        let result = tokio.block_on(async {
            let result = poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await;
            if result.is_ready() {
                return result;
            }
            tokio::task::yield_now().await;
            poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
        });
        if let Poll::Ready(result) = result {
            return Some(result);
        }
        std::thread::sleep(
            Duration::from_micros(50).min(deadline.saturating_duration_since(Instant::now())),
        );
    }
    None
}

#[derive(Default)]
struct ResultBody {
    cursor: Option<BytesCursor>,
    buffer: Buffer,
    drained: VecDeque<Buffer>,
    error: Option<ChError>,
    abandoned: bool,
}

impl ResultBody {
    async fn drain(&mut self, limit: usize, dropped: &Notify) -> bool {
        let mut remaining = self.buffer.len() + self.drained.iter().map(Buffer::len).sum::<usize>();
        let mut cancelled = pin!(dropped.notified());
        // Keep the last received chunk if it crossed the limit so the reader can resume.
        while remaining <= limit {
            let Some(cursor) = self.cursor.as_mut() else {
                return true;
            };
            let chunk = poll_fn(|cx| {
                if cancelled.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(None);
                }
                cursor.poll_next(cx).map(Some)
            })
            .await;
            let Some(chunk) = chunk else {
                self.abort();
                tokio::task::yield_now().await;
                return true;
            };
            match chunk {
                Ok(Some(bytes)) => {
                    remaining += bytes.len();
                    self.drained.push_back(bytes.into());
                }
                Ok(None) => self.cursor = None,
                Err(e) => {
                    self.finish_cursor_error(&e);
                    self.error = Some(e);
                    self.abort();
                }
            }
        }
        false
    }

    fn abort(&mut self) -> bool {
        let closed = self.cursor.take().is_some();
        self.abandoned |= closed;
        closed
    }

    fn finish_cursor_error(&mut self, error: &ChError) {
        if matches!(error, ChError::BadResponse(_))
            && self
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.received_bytes() == 0)
        {
            // clickhouse-rs collects the HTTP error body before returning it.
            self.cursor = None;
        }
    }

    fn discard_short_tail(&mut self, tokio: &TokioContext) {
        let Some(cursor) = self.cursor.as_mut() else {
            return;
        };
        let deadline = Instant::now() + DROP_DRAIN_TIME;
        let mut bytes = 0;
        while bytes < DROP_DRAIN_LIMIT && Instant::now() < deadline {
            match drive_until(tokio, deadline, cursor.next()) {
                Some(Ok(Some(chunk))) => bytes += chunk.len(),
                Some(Ok(None)) => {
                    self.cursor = None;
                    return;
                }
                Some(Err(error)) => {
                    self.finish_cursor_error(&error);
                    return;
                }
                None => return,
            }
        }
    }

    async fn next(
        &mut self,
        decoder: &mut StreamDecoder,
    ) -> Result<Option<RecordBatch>, ArrowError> {
        loop {
            if !self.buffer.is_empty() {
                if let Some(batch) = decoder.decode(&mut self.buffer)? {
                    return Ok(Some(batch));
                }
            } else if let Some(buffer) = self.drained.pop_front() {
                self.buffer = buffer;
            } else if let Some(error) = self.error.take() {
                return Err(ArrowError::ExternalError(error.into()));
            } else if let Some(cursor) = self.cursor.as_mut() {
                match cursor.next().await {
                    Ok(Some(bytes)) => self.buffer = bytes.into(),
                    Ok(None) => self.cursor = None,
                    Err(error) => {
                        self.finish_cursor_error(&error);
                        return Err(ArrowError::ExternalError(error.into()));
                    }
                }
            } else {
                decoder.finish()?;
                if decoder.schema().is_some() {
                    // finish() accepts EOF between messages. A finished decoder consumes no input.
                    let mut marker = Buffer::from([0u8; 4].as_slice());
                    let _ = decoder.decode(&mut marker);
                    if marker.is_empty() {
                        return Err(ArrowError::IpcError("Missing end-of-stream marker".into()));
                    }
                }
                return Ok(None);
            }
        }
    }
}

pub(crate) struct ArrowStreamReader {
    tokio: TokioContext,
    body: Arc<ProcessOwned<SharedBody>>,
    decoder: Option<StreamDecoder>,
    schema: SchemaRef,
    first_batch: Option<RecordBatch>,
}

impl ArrowStreamReader {
    pub(crate) fn begin(
        tokio: &TokioContext,
        client: &AugmentedClient,
        active: &mut Option<ActiveResult>,
        cursor: BytesCursor,
    ) -> Result<Self, ArrowError> {
        let body = Arc::new(ProcessOwned::new(SharedBody {
            body: Mutex::new(ResultBody {
                cursor: Some(cursor),
                ..Default::default()
            }),
            dropped: Notify::new(),
        }));
        *active = Some(ActiveResult {
            body: body.clone(),
            client: client.clone(),
        });
        let mut reader = Self {
            tokio: tokio.clone(),
            body,
            decoder: Some(StreamDecoder::new()),
            schema: Schema::empty().into(),
            first_batch: None,
        };
        reader.first_batch = reader.next().transpose()?;
        if let Some(schema) = reader.decoder.as_ref().and_then(StreamDecoder::schema) {
            reader.schema = schema;
        }
        Ok(reader)
    }
}

impl RecordBatchReader for ArrowStreamReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

impl Iterator for ArrowStreamReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let decoder = self.decoder.as_mut()?;
        if let Err(error) = self.tokio.check_process() {
            self.decoder = None;
            return Some(Err(ArrowError::ExternalError(error.into())));
        }
        if let Some(first_batch) = self.first_batch.take() {
            return Some(Ok(first_batch));
        }
        let mut body = self.body.lock();
        let result = self.tokio.block_on(body.next(decoder));
        if !matches!(result, Ok(Some(_))) {
            if let Some(schema) = decoder.schema() {
                self.schema = schema;
            }
            if result.is_err() && body.abort() {
                self.tokio.block_on(tokio::task::yield_now());
            }
            self.decoder = None;
        }
        result.transpose()
    }
}

impl Drop for ArrowStreamReader {
    fn drop(&mut self) {
        if !self.body.is_current_process() {
            return;
        }
        self.body.dropped.notify_one();
        let mut body = self.body.lock();
        body.drained.clear();
        body.buffer = Buffer::default();
        let can_drive_runtime =
            tokio::runtime::Handle::try_current().is_err_and(|error| error.is_missing_context());
        if can_drive_runtime {
            body.discard_short_tail(&self.tokio);
        }
        if body.abort() && can_drive_runtime {
            // Let hyper close the socket on a current-thread runtime.
            self.tokio.block_on(tokio::task::yield_now());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::record_batch;
    use arrow_ipc::writer::StreamWriter;
    use clickhouse::Compression;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    #[test]
    fn drain_past_limit_preserves_the_result() {
        let batch = record_batch!(("n", UInt64, [1, 2, 3])).unwrap();
        let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.write(&batch).unwrap();
        let ipc = writer.into_inner().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            assert_ne!(socket.read(&mut [0; 4096]).unwrap(), 0);
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                ipc.len()
            )
            .unwrap();
            socket.write_all(&ipc).unwrap();
        });

        let tokio = TokioContext::new_current_thread().unwrap();
        let client = AugmentedClient::new(
            Client::default()
                .with_url(url)
                .with_compression(Compression::None),
        );
        let cursor = {
            let _guard = tokio.enter();
            client
                .query_raw("SELECT 1")
                .fetch_bytes("ArrowStream")
                .unwrap()
        };
        let slot = ResultSlot::default();
        let mut reader = {
            let mut active = slot.prepare(&tokio).unwrap();
            ArrowStreamReader::begin(&tokio, &client, &mut active, cursor).unwrap()
        };
        for _ in 0..2 {
            let error = slot.prepare_with_limit(&tokio, 64).err().unwrap();
            assert_eq!(error.status, Status::InvalidState);
        }
        assert_eq!(reader.next().unwrap().unwrap(), batch);
        assert_eq!(reader.next().unwrap().unwrap(), batch);
        assert!(reader.next().is_none());
        assert!(slot.prepare(&tokio).is_ok());
        server.join().unwrap();
    }

    #[test]
    fn arrow_end_marker_is_required_after_schema() {
        let batch = record_batch!(("n", UInt64, [1])).unwrap();
        let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        let ipc = Buffer::from(writer.into_inner().unwrap());
        let tokio = TokioContext::new_current_thread().unwrap();

        for buffer in [ipc.clone(), ipc.slice_with_length(0, ipc.len() - 8)] {
            let has_marker = buffer.len() == ipc.len();
            let mut body = ResultBody {
                buffer,
                ..Default::default()
            };
            let mut decoder = StreamDecoder::new();
            assert_eq!(
                tokio.block_on(body.next(&mut decoder)).unwrap(),
                Some(batch.clone())
            );
            let end = tokio.block_on(body.next(&mut decoder));
            if has_marker {
                assert!(end.unwrap().is_none());
            } else {
                assert!(
                    matches!(end, Err(ArrowError::IpcError(msg)) if msg == "Missing end-of-stream marker")
                );
            }
        }
    }
}
