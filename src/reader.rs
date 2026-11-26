use std::{
    fs::File,
    io::{BufRead, BufReader},
    path::Path,
    str,
};

use crate::errors::AnnotatetorError;
use chardetng::{EncodingDetector, Iso2022JpDetection, Utf8Detection};
use encoding_rs::{Encoding, UTF_8};
use flate2::read::MultiGzDecoder;
use httparse::{EMPTY_HEADER, Response};
use warc::{RecordIter, WarcReader};

/// WARC/Shard instance, generic over reader type.
///
///
/// Be aware that CommonCrawl files are gzipped and need
/// a multi gz decoder (such as [MultiGzDecoder]).
pub struct Warc<T> {
    pub iter: RecordIter<T>,
}

// pub struct RecordIter<T: Iterator<Item = BufReader<MultiGzDecoder<File>>>> {
// pub struct RecordIter<T: Iterator<Item = Result<(RawRecordHeader, std::vec::Vec<u8>), warc::Error>>>
// {
//     iter: T,
// }

/// Wet reader using [MultiGzDecoder] over a [File].
impl Warc<BufReader<MultiGzDecoder<File>>> {
    /// Create a new reader from a gzipped WET file.
    pub fn from_path_gzip<P: AsRef<Path>>(path: P) -> Result<Self, AnnotatetorError> {
        // TODO: ensure that path is dir.
        let gzip_file = File::open(path)?;
        let gzip_stream = MultiGzDecoder::new(gzip_file);

        // we use a different reader from the default one in the warc crate to
        // manage multipart gzipped content.
        let bufreader = BufReader::new(gzip_stream);

        let reader = WarcReader::new(bufreader);

        let x = reader.iter_records();
        Ok(Self { iter: x })
    }
}

#[allow(dead_code)]
impl<T: BufRead> Warc<T> {
    pub fn new(reader: T) -> Self {
        let reader = WarcReader::new(reader);
        let iter = reader.iter_records();
        Self { iter }
    }
}

pub fn parse_http_response(raw: &[u8]) -> Option<(Vec<(String, String)>, &str)> {
    let mut headers = [EMPTY_HEADER; 64];
    let mut res = Response::new(&mut headers);

    let status = res.parse(raw).ok()?;
    let header_len = match status {
        httparse::Status::Complete(len) => len,
        _ => return None,
    };

    let header_map = res
        .headers
        .iter()
        .map(|h| {
            (
                h.name.to_string(),
                String::from_utf8_lossy(h.value).into_owned(),
            )
        })
        .collect();

    let body = str::from_utf8(&raw[header_len..]).ok()?;
    Some((header_map, body))
}

/// Splits raw HTTP response into headers and body bytes, without decoding body.
///
/// Unlike [parse_http_response], this does not assume UTF-8, so the body can be
/// decoded later with the record's actual charset.
pub fn split_http_response(raw: &[u8]) -> Option<(Vec<(String, String)>, &[u8])> {
    let mut headers = [EMPTY_HEADER; 64];
    let mut res = Response::new(&mut headers);

    let header_len = match res.parse(raw).ok()? {
        httparse::Status::Complete(len) => len,
        _ => return None,
    };

    let header_map = res
        .headers
        .iter()
        .map(|h| {
            (
                h.name.to_string(),
                String::from_utf8_lossy(h.value).into_owned(),
            )
        })
        .collect();

    Some((header_map, &raw[header_len..]))
}

/// Extracts the value of `field` (e.g. `charset-detected`) from a Common Crawl
/// metadata record body.
pub fn parse_metadata_field(raw: &[u8], field: &str) -> Option<String> {
    let prefix = format!("{field}:");
    str::from_utf8(raw)
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix(prefix.as_str()))
        .map(|value| value.trim().to_string())
}

/// How a response body was decoded, from most to least trusted.
#[derive(Debug, Clone, Copy)]
pub enum CharsetSource {
    /// Common Crawl's `charset-detected` decoded the body without errors.
    Cc,
    /// Common Crawl's `charset-detected` decoded the body, but some bytes were invalid.
    CcLossy,
    /// No usable tag; detected as UTF-8.
    DetectedUtf8,
    /// No usable tag; detected as a multi-byte encoding (e.g. GBK, Shift_JIS).
    DetectedMultiByte,
    /// No usable tag; detected as a single-byte encoding. These never fail to decode,
    /// so a wrong guess goes unnoticed: least trusted.
    DetectedSingleByte,
}

impl CharsetSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            CharsetSource::Cc => "cc",
            CharsetSource::CcLossy => "cc_lossy",
            CharsetSource::DetectedUtf8 => "detected_utf8",
            CharsetSource::DetectedMultiByte => "detected_multi_byte",
            CharsetSource::DetectedSingleByte => "detected_single_byte",
        }
    }
}

/// A response body decoded to UTF-8, with how it was decoded.
pub struct DecodedBody {
    pub text: String,
    pub encoding: &'static str,
    pub source: CharsetSource,
    /// Share of characters that are U+FFFD replacements for invalid bytes.
    pub replacement_ratio: f32,
}

/// Decodes a response body to UTF-8.
///
/// Uses Common Crawl's `charset-detected` if it names a known encoding, otherwise
/// detects the encoding from the body. Invalid bytes are replaced with U+FFFD and
/// counted, never dropped silently.
pub fn decode_body(body: &[u8], cc_charset: Option<&str>) -> DecodedBody {
    let cc_encoding = cc_charset.and_then(|label| Encoding::for_label(label.as_bytes()));
    let (encoding, from_cc) = match cc_encoding {
        Some(encoding) => (encoding, true),
        None => (detect_encoding(body), false),
    };

    let (text, had_errors) = encoding.decode_without_bom_handling(body);

    let source = if from_cc {
        if had_errors {
            CharsetSource::CcLossy
        } else {
            CharsetSource::Cc
        }
    } else if encoding == UTF_8 {
        CharsetSource::DetectedUtf8
    } else if encoding.is_single_byte() {
        CharsetSource::DetectedSingleByte
    } else {
        CharsetSource::DetectedMultiByte
    };

    let replacement_ratio = replacement_ratio(&text);
    DecodedBody {
        text: text.into_owned(),
        encoding: encoding.name(),
        source,
        replacement_ratio,
    }
}

/// Guesses the encoding of `body` from its first 64 KB.
fn detect_encoding(body: &[u8]) -> &'static Encoding {
    let sample = &body[..body.len().min(64 * 1024)];
    let mut detector = EncodingDetector::new(Iso2022JpDetection::Deny);
    detector.feed(sample, true);
    detector.guess(None, Utf8Detection::Allow)
}

/// Share of characters in `text` that are U+FFFD replacement characters.
fn replacement_ratio(text: &str) -> f32 {
    let total = text.chars().count();
    if total == 0 {
        return 0.0;
    }
    let replaced = text.chars().filter(|&c| c == '\u{FFFD}').count();
    replaced as f32 / total as f32
}
