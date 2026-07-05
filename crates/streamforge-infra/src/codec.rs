//! A Parquet [`SegmentCodec`]: encodes a batch of events into a columnar
//! Parquet blob and decodes it back, using Arrow arrays under the hood.

use std::sync::Arc;

use arrow::array::{Array, BinaryArray, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use streamforge_core::{PortError, SegmentCodec};
use streamforge_types::{RawEvent, StreamId};

/// Column names in the segment schema.
mod col {
    pub const STREAM: usize = 0;
    pub const TIMESTAMP: usize = 1;
    pub const KEY: usize = 2;
    pub const PAYLOAD: usize = 3;
}

/// Builds the fixed Arrow schema for a segment.
#[must_use]
fn segment_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("stream", DataType::Utf8, false),
        Field::new("timestamp", DataType::Int64, false),
        Field::new("key", DataType::Utf8, false),
        Field::new("payload", DataType::Binary, false),
    ]))
}

/// Encodes/decodes events as Snappy-compressed Parquet.
#[derive(Debug, Clone, Default)]
pub struct ParquetSegmentCodec;

impl ParquetSegmentCodec {
    /// Creates a new codec.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl SegmentCodec for ParquetSegmentCodec {
    fn encode(&self, events: &[RawEvent]) -> Result<Bytes, PortError> {
        let schema = segment_schema();
        let streams: StringArray = events.iter().map(|e| Some(e.stream.as_str())).collect();
        let timestamps = Int64Array::from(events.iter().map(|e| e.timestamp).collect::<Vec<_>>());
        let keys: StringArray = events.iter().map(|e| Some(e.key.as_str())).collect();
        let payloads: BinaryArray = events.iter().map(|e| Some(e.payload.as_slice())).collect();

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(streams),
                Arc::new(timestamps),
                Arc::new(keys),
                Arc::new(payloads),
            ],
        )
        .map_err(|e| PortError::Codec(e.to_string()))?;

        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props))
            .map_err(|e| PortError::Codec(e.to_string()))?;
        writer
            .write(&batch)
            .map_err(|e| PortError::Codec(e.to_string()))?;
        writer
            .close()
            .map_err(|e| PortError::Codec(e.to_string()))?;
        Ok(Bytes::from(buf))
    }

    fn decode(&self, blob: &Bytes) -> Result<Vec<RawEvent>, PortError> {
        let builder = ParquetRecordBatchReaderBuilder::try_new(blob.clone())
            .map_err(|e| PortError::Codec(e.to_string()))?;
        let reader = builder
            .build()
            .map_err(|e| PortError::Codec(e.to_string()))?;

        let mut out = Vec::new();
        for batch in reader {
            let batch = batch.map_err(|e| PortError::Codec(e.to_string()))?;
            let streams = downcast::<StringArray>(&batch, col::STREAM)?;
            let timestamps = downcast::<Int64Array>(&batch, col::TIMESTAMP)?;
            let keys = downcast::<StringArray>(&batch, col::KEY)?;
            let payloads = downcast::<BinaryArray>(&batch, col::PAYLOAD)?;

            for i in 0..batch.num_rows() {
                let stream = StreamId::parse(streams.value(i))
                    .map_err(|e| PortError::Codec(e.to_string()))?;
                let ev = RawEvent::new(
                    stream,
                    timestamps.value(i),
                    keys.value(i),
                    payloads.value(i).to_vec(),
                )
                .map_err(|e| PortError::Codec(e.to_string()))?;
                out.push(ev);
            }
        }
        Ok(out)
    }
}

fn downcast<T: Array + 'static>(batch: &RecordBatch, index: usize) -> Result<&T, PortError> {
    batch
        .column(index)
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| PortError::Codec(format!("column {index} has unexpected type")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(ts: i64, key: &str, payload: &[u8]) -> RawEvent {
        RawEvent::new(StreamId::parse("robot").unwrap(), ts, key, payload.to_vec()).unwrap()
    }

    #[test]
    fn roundtrip_preserves_events() {
        let codec = ParquetSegmentCodec::new();
        let events = vec![ev(1, "a", b"one"), ev(2, "b", b"two"), ev(3, "a", b"")];
        let blob = codec.encode(&events).unwrap();
        assert!(!blob.is_empty());
        let decoded = codec.decode(&blob).unwrap();
        assert_eq!(decoded, events);
    }

    #[test]
    fn decode_rejects_garbage() {
        let codec = ParquetSegmentCodec::new();
        let err = codec
            .decode(&Bytes::from_static(b"not parquet"))
            .unwrap_err();
        assert_eq!(err.code(), "codec");
    }
}
