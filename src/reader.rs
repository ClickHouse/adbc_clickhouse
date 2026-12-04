use crate::TokioContext;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_schema::{ArrowError, Schema, SchemaRef};
use clickhouse::error::Error as ChError;
use clickhouse::query::BytesCursor;

pub(crate) struct ArrowStreamReader {
    tokio: TokioContext,
    cursor: BytesCursor,
    buffer: Buffer,
    decoder: StreamDecoder,
    schema: SchemaRef,
    first_batch: Option<RecordBatch>,
}

impl ArrowStreamReader {
    pub(crate) async fn begin(
        tokio: TokioContext,
        mut cursor: BytesCursor,
    ) -> Result<Self, ArrowError> {
        let mut buffer = Buffer::default();
        let mut decoder = StreamDecoder::new();

        // We need to read the schema message so that `RecordBatchReader::schema()` is infallible.
        // This entails reading up to, and storing, the first record batch if applicable.
        let first_batch = next_batch(&mut cursor, &mut buffer, &mut decoder).await?;

        let schema = decoder
            .schema()
            // Empty result, possibly because the query was DDL; don't error.
            // https://github.com/ClickHouse/adbc_clickhouse/issues/49
            .unwrap_or_else(|| Schema::empty().into());

        Ok(Self {
            tokio,
            cursor,
            buffer,
            decoder,
            schema,
            first_batch,
        })
    }
}

async fn next_batch(
    cursor: &mut BytesCursor,
    buffer: &mut Buffer,
    decoder: &mut StreamDecoder,
) -> Result<Option<RecordBatch>, ArrowError> {
    loop {
        if buffer.is_empty() {
            let Some(bytes) = cursor.next().await.map_err(ch_error_to_arrow_error)? else {
                decoder.finish()?;
                return Ok(None);
            };
            *buffer = bytes.into();
        }

        if let Some(batch) = decoder.decode(buffer)? {
            return Ok(Some(batch));
        }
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
        if let Some(first_batch) = self.first_batch.take() {
            return Some(Ok(first_batch));
        }

        self.tokio
            .block_on(next_batch(
                &mut self.cursor,
                &mut self.buffer,
                &mut self.decoder,
            ))
            .transpose()
    }
}

fn ch_error_to_arrow_error(e: ChError) -> ArrowError {
    ArrowError::ExternalError(e.into())
}
