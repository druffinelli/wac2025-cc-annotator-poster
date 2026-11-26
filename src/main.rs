use std::{collections::BTreeMap, fs, time::Instant};

use clap::Parser;
use nanohtml2text::html2text;
use walkdir::{DirEntry, WalkDir};
use warc::{RecordType, WarcHeader};

// mod annotators;
mod cli;
//mod parquet;
mod errors;
mod extracted;
mod reader;

use extracted::{ExtractedRecord, ExtractedWriter};
use reader::CharsetSource;

/// A response record waiting for its metadata record.
struct PendingResponse {
    id: String,
    url: Option<String>,
    date: String,
    body: Vec<u8>,
}

#[tokio::main]
async fn main() {
    let cli = cli::Cli::parse();
    //annotators::annotate(&cli.src, &cli.dst, cli.threads).await;
    let file_paths: Vec<DirEntry> = WalkDir::new(&cli.src)
        .into_iter()
        .filter_map(Result::ok)
        .filter(|e| e.file_type().is_file())
        .filter(|e| e.file_name().to_str().unwrap().ends_with(".warc.gz"))
        .collect();

    fs::create_dir_all(&cli.dst).unwrap();

    for file in file_paths {
        let start = Instant::now();
        let file_name = file.file_name().to_str().unwrap();
        let stem = file_name.strip_suffix(".warc.gz").unwrap();

        // Write to a .tmp file and rename at the end, so a finished
        // Parquet file is always complete.
        let parquet_path = cli.dst.join(format!("{stem}.parquet"));
        let tmp_path = cli.dst.join(format!("{stem}.parquet.tmp"));

        // Already extracted in an earlier run: the .parquet only exists once complete.
        if parquet_path.exists() {
            println!("{file_name}: already extracted, skipping");
            continue;
        }
        let mut writer = ExtractedWriter::create(&tmp_path);

        let tmp_path = cli.dst.join(format!("{stem}.parquet.tmp"));
        let mut writer = ExtractedWriter::create(&tmp_path);

        let warc = reader::Warc::from_path_gzip(file.path()).unwrap();

        let mut record_types: BTreeMap<String, u64> = BTreeMap::new();
        let mut charsets: BTreeMap<String, u64> = BTreeMap::new();
        let mut sources: BTreeMap<&str, u64> = BTreeMap::new();
        // Records per source with at least one U+FFFD in the decoded text.
        let mut with_replacements: BTreeMap<&str, u64> = BTreeMap::new();
        let mut detected_encodings: BTreeMap<&str, u64> = BTreeMap::new();
        let mut http_parse_errors: u64 = 0;
        let mut pairing_mismatches: u64 = 0;
        let mut rows_written: u64 = 0;
        let mut last_response: Option<PendingResponse> = None;

        for record in warc.iter {
            let record = record.unwrap();
            *record_types
                .entry(record.warc_type().to_string())
                .or_default() += 1;

            match record.warc_type() {
                RecordType::Response => {
                    last_response = match reader::split_http_response(record.body()) {
                        Some((_headers, body)) => Some(PendingResponse {
                            id: record.warc_id().to_string(),
                            url: record.header(WarcHeader::TargetURI).map(|u| u.into_owned()),
                            date: record.date().to_rfc3339(),
                            body: body.to_vec(),
                        }),
                        None => {
                            http_parse_errors += 1;
                            None
                        }
                    };
                }
                RecordType::Metadata => {
                    let Some(response) = last_response.take() else {
                        continue;
                    };
                    // The metadata record must point at the response we're holding.
                    if record.header(WarcHeader::ConcurrentTo).as_deref() != Some(response.id.as_str()) {
                        pairing_mismatches += 1;
                        continue;
                    }

                    let cc_charset = reader::parse_metadata_field(record.body(), "charset-detected");
                    let cc_languages = reader::parse_metadata_field(record.body(), "languages-cld2");
                    *charsets
                        .entry(cc_charset.clone().unwrap_or_else(|| "<none>".to_string()))
                        .or_default() += 1;

                    let decoded = reader::decode_body(&response.body, cc_charset.as_deref());
                    let source = decoded.source.as_str();
                    *sources.entry(source).or_default() += 1;
                    if decoded.replacement_ratio > 0.0 {
                        *with_replacements.entry(source).or_default() += 1;
                    }
                    if !matches!(decoded.source, CharsetSource::Cc | CharsetSource::CcLossy) {
                        *detected_encodings.entry(decoded.encoding).or_default() += 1;
                    }

                    writer.write(&ExtractedRecord {
                        warc_record_id: response.id,
                        url: response.url,
                        warc_date: response.date,
                        cc_charset,
                        cc_languages,
                        encoding: decoded.encoding,
                        charset_source: source,
                        replacement_ratio: decoded.replacement_ratio,
                        text: html2text(&decoded.text),
                    });
                    rows_written += 1;
                }
                _ => {}
            }
        }

        writer.close();
        fs::rename(&tmp_path, &parquet_path).unwrap();

        let stats = serde_json::json!({
            "file": file_name,
            "record_types": record_types,
            "http_parse_errors": http_parse_errors,
            "pairing_mismatches": pairing_mismatches,
            "rows_written": rows_written,
            "charsets": charsets,
            "charset_source": sources,
            "records_with_replacements": with_replacements,
            "detected_encodings": detected_encodings,
            "seconds": start.elapsed().as_secs_f64(),
        });
        let stats_path = cli.dst.join(format!("{stem}.stats.json"));
        fs::write(&stats_path, serde_json::to_string_pretty(&stats).unwrap()).unwrap();
        println!("{file_name}: {rows_written} rows, {:.1}s", start.elapsed().as_secs_f64());
    }
}