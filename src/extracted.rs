use std::{fs::File, path::Path, sync::Arc};

use arrow::{
    array::{ArrayBuilder, ArrayRef, Float32Builder, LargeStringBuilder, RecordBatch, StringBuilder},
    datatypes::{DataType, Field, Schema, SchemaRef},
};
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};

/// Rows per Parquet row group.
const ROW_GROUP_SIZE: usize = 10_000;

/// One decoded response record, ready to be written to Parquet.
pub struct ExtractedRecord {
    pub warc_record_id: String,
    pub url: Option<String>,
    pub warc_date: String,
    pub cc_charset: Option<String>,
    pub cc_languages: Option<String>,
    pub encoding: &'static str,
    pub charset_source: &'static str,
    pub replacement_ratio: f32,
    pub text: String,
}

/// Schema of the extracted-text Parquet files.
fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("warc_record_id", DataType::Utf8, false),
        Field::new("url", DataType::Utf8, true),
        Field::new("warc_date", DataType::Utf8, false),
        Field::new("cc_charset", DataType::Utf8, true),
        Field::new("cc_languages", DataType::Utf8, true),
        Field::new("encoding", DataType::Utf8, false),
        Field::new("charset_source", DataType::Utf8, false),
        Field::new("replacement_ratio", DataType::Float32, false),
        Field::new("text", DataType::LargeUtf8, false),
    ]))
}

/// Accumulates [ExtractedRecord]s column by column.
#[derive(Default)]
struct ExtractedBuilder {
    warc_record_id: StringBuilder,
    url: StringBuilder,
    warc_date: StringBuilder,
    cc_charset: StringBuilder,
    cc_languages: StringBuilder,
    encoding: StringBuilder,
    charset_source: StringBuilder,
    replacement_ratio: Float32Builder,
    text: LargeStringBuilder,
}

impl ExtractedBuilder {
    fn append(&mut self, record: &ExtractedRecord) {
        self.warc_record_id.append_value(&record.warc_record_id);
        self.url.append_option(record.url.as_ref());
        self.warc_date.append_value(&record.warc_date);
        self.cc_charset.append_option(record.cc_charset.as_ref());
        self.cc_languages.append_option(record.cc_languages.as_ref());
        self.encoding.append_value(record.encoding);
        self.charset_source.append_value(record.charset_source);
        self.replacement_ratio.append_value(record.replacement_ratio);
        self.text.append_value(&record.text);
    }

    fn len(&self) -> usize {
        self.warc_record_id.len()
    }

    fn finish(&mut self) -> RecordBatch {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(self.warc_record_id.finish()),
            Arc::new(self.url.finish()),
            Arc::new(self.warc_date.finish()),
            Arc::new(self.cc_charset.finish()),
            Arc::new(self.cc_languages.finish()),
            Arc::new(self.encoding.finish()),
            Arc::new(self.charset_source.finish()),
            Arc::new(self.replacement_ratio.finish()),
            Arc::new(self.text.finish()),
        ];
        RecordBatch::try_new(schema(), columns).unwrap()
    }
}

/// Writes [ExtractedRecord]s to a ZSTD-compressed Parquet file.
pub struct ExtractedWriter {
    builder: ExtractedBuilder,
    writer: ArrowWriter<File>,
}

impl ExtractedWriter {
    pub fn create(path: &Path) -> Self {
        let file = File::create(path).unwrap();
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
            .build();
        let writer = ArrowWriter::try_new(file, schema(), Some(properties)).unwrap();
        Self {
            builder: ExtractedBuilder::default(),
            writer,
        }
    }

    pub fn write(&mut self, record: &ExtractedRecord) {
        self.builder.append(record);
        if self.builder.len() >= ROW_GROUP_SIZE {
            self.flush();
        }
    }

    /// Writes the buffered rows as one row group.
    fn flush(&mut self) {
        let batch = self.builder.finish();
        self.writer.write(&batch).unwrap();
        self.writer.flush().unwrap();
    }

    pub fn close(mut self) {
        if self.builder.len() > 0 {
            self.flush();
        }
        self.writer.close().unwrap();
    }
}