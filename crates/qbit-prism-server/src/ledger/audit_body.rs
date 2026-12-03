//! What `qbit_pool_audit_bundles.canonical_audit_bytes` holds (#913).
//!
//! The column holds an audit's canonical bytes in one of two
//! representations, told apart by their first bytes:
//!
//! - **raw**: the canonical bytes themselves, a JSON object. Every row 3.1
//!   and earlier wrote, and what `PRISM_AUDIT_BODY_CODEC=raw` (the default)
//!   still writes.
//! - **envelope**: a 48-byte header and one zstd frame of the canonical
//!   bytes. A JSON text cannot begin with a NUL byte, so the magic below can
//!   never be mistaken for a raw body, nor a raw body for an envelope.
//!
//! ```text
//! offset  size  field
//!      0     4  magic: 00 51 41 42 ("\0QAB")
//!      4     1  version: 1
//!      5     1  codec: 1 = zstd
//!      6     2  reserved: 00 00
//!      8     8  decoded length, unsigned big-endian, 1..=MAX_DECODED_LEN
//!     16    32  SHA-256 of the decoded bytes
//!     48     -  exactly one zstd frame that records its content size
//! ```
//!
//! The artifact's identity stays the SHA-256 of the decoded bytes, the row's
//! `audit_bundle_sha256`: the header carries it so a reader refuses an
//! envelope written for another body before decompressing anything, and so
//! SQL (the recovery-evidence export) can read what an envelope claims
//! without a decoder. NULL still means "not stored", so every check that
//! asks whether an audit is sealed or imported (`canonical_audit_bytes IS
//! NULL`) is unchanged.
//!
//! EP-VALIDATION: every field is checked at this one boundary, before any
//! allocation proportional to the body. The decoded length is bounded by
//! [`MAX_DECODED_LEN`], PostgreSQL's own limit on one raw value, so an
//! envelope never decodes to more than a raw row could have held. The frame
//! is decoded in one pass into a buffer of exactly the declared length, which
//! zstd never grows: a frame that would produce more fails as it reaches the
//! end of the buffer, and the decoder's own state is a fixed size whatever
//! window the frame declares. Corrupt, truncated, oversized or mislabelled
//! input is an error; the bytes are returned only after their SHA-256 matched
//! both the header and the row.
//!
//! EP-COMPAT: a release without this module reads an envelope as raw bytes,
//! finds their digest wrong and refuses the row, so it never serves different
//! bytes. A header with another version or codec is refused here by name.
use anyhow::{bail, ensure, Result};
use sha2::{Digest, Sha256};

/// The first four bytes of every envelope.
pub const ENVELOPE_MAGIC: [u8; 4] = *b"\0QAB";
/// The one header layout this binary reads and writes.
pub const ENVELOPE_VERSION: u8 = 1;
/// Bytes before the codec's stream.
pub const ENVELOPE_HEADER_LEN: usize = 48;
/// The largest body an envelope may hold: 1 GiB, PostgreSQL's limit on one
/// field value, so an envelope never holds a body that could not have been
/// stored raw, and a decode never allocates more than a raw read of the same
/// row would have.
pub const MAX_DECODED_LEN: u64 = 1 << 30;
/// zstd level 9 with long-distance matching over the whole body. A body holds
/// its share window twice, about half a body apart (`shares` and
/// `reward_manifest.shares`), which only a window that spans the body can
/// find. Measured on synthetic native bodies of 16, 51 and 303 MB:
/// 17.1x, 17.2x and 16.1x, against 8.8x, 8.1x and 6.9x for gzip -9 and
/// about 5x for PostgreSQL's own LZ4, at 150 to 250 MB/s to compress and over
/// 2 GB/s to decompress; the levels from 16 up gain 10 to 20% more at a
/// twentieth of the speed. The level is not part of the format.
pub const ZSTD_LEVEL: i32 = 9;
/// The smallest and largest zstd window used. The window is the smallest
/// power of two that spans the body; 2^30 spans [`MAX_DECODED_LEN`].
const MIN_WINDOW_LOG: u32 = 10;
const MAX_WINDOW_LOG: u32 = 30;

/// The codec byte of an envelope.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EnvelopeCodec {
    Zstd,
}

impl EnvelopeCodec {
    const ZSTD: u8 = 1;

    fn from_byte(byte: u8) -> Result<Self> {
        match byte {
            Self::ZSTD => Ok(Self::Zstd),
            other => bail!(
                "stored canonical audit envelope names codec {other}, which this release does not know"
            ),
        }
    }

    fn byte(self) -> u8 {
        match self {
            Self::Zstd => Self::ZSTD,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Zstd => "zstd",
        }
    }
}

/// What `share-archive seal`, `import-audits` and `audit-bodies` write into
/// `canonical_audit_bytes`: `PRISM_AUDIT_BODY_CODEC`, `raw` unless set.
/// Every release that reads envelopes reads both, so this decides only what
/// new writes look like. `zstd` must wait until every frontend, public API
/// and tool host that reads this database runs a release that reads
/// envelopes (docs/prism-audit-body-compression.md).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AuditBodyCodec {
    #[default]
    Raw,
    Zstd,
}

impl AuditBodyCodec {
    /// The setting's name.
    pub const SETTING: &'static str = "PRISM_AUDIT_BODY_CODEC";

    /// `raw` or `zstd`; any other value is refused by name, never treated as
    /// the default.
    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "raw" => Ok(Self::Raw),
            "zstd" => Ok(Self::Zstd),
            other => bail!("{} must be raw or zstd, not {other:?}", Self::SETTING),
        }
    }

    /// The setting from the environment: unset, empty or only whitespace is
    /// `raw`; a value that is not valid Unicode is refused; any other value is
    /// parsed as it is, so one with surrounding space is refused as
    /// [`AuditBodyCodec::parse`] refuses it.
    pub fn from_env() -> Result<Self> {
        Self::from_env_value(std::env::var(Self::SETTING))
    }

    /// [`AuditBodyCodec::from_env`] on a value already read.
    pub fn from_env_value(value: Result<String, std::env::VarError>) -> Result<Self> {
        match value {
            Err(std::env::VarError::NotPresent) => Ok(Self::Raw),
            Err(std::env::VarError::NotUnicode(_)) => {
                bail!("{} is not valid Unicode", Self::SETTING)
            }
            Ok(value) if value.trim().is_empty() => Ok(Self::Raw),
            Ok(value) => Self::parse(&value),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Zstd => "zstd",
        }
    }

    /// The value to store for canonical bytes already proved against their
    /// digest: the bytes themselves, or an envelope that has been decoded
    /// again with [`canonical_from_stored`] and found to give them back.
    /// Proportional to the body, so it belongs on a blocking thread.
    pub fn store(self, canonical: Vec<u8>) -> Result<Vec<u8>> {
        match self {
            Self::Raw => Ok(canonical),
            Self::Zstd => encode_verified(&canonical),
        }
    }
}

impl std::fmt::Display for AuditBodyCodec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// An envelope's header, every field checked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EnvelopeHeader {
    pub codec: EnvelopeCodec,
    pub decoded_len: u64,
    pub digest: [u8; 32],
}

impl EnvelopeHeader {
    pub fn digest_hex(&self) -> String {
        hex::encode(self.digest)
    }

    fn to_bytes(self) -> [u8; ENVELOPE_HEADER_LEN] {
        let mut header = [0u8; ENVELOPE_HEADER_LEN];
        header[..4].copy_from_slice(&ENVELOPE_MAGIC);
        header[4] = ENVELOPE_VERSION;
        header[5] = self.codec.byte();
        header[8..16].copy_from_slice(&self.decoded_len.to_be_bytes());
        header[16..48].copy_from_slice(&self.digest);
        header
    }
}

/// How a stored value is represented, from its first bytes alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Representation {
    Raw,
    Envelope,
}

impl Representation {
    /// Any value that begins with [`ENVELOPE_MAGIC`] is an envelope, valid or
    /// not; everything else is raw. A prefix shorter than the magic that
    /// matches it so far (only a truncated envelope can) is an envelope too.
    pub fn of(stored: &[u8]) -> Self {
        let n = stored.len().min(ENVELOPE_MAGIC.len());
        if n > 0 && stored[..n] == ENVELOPE_MAGIC[..n] {
            Self::Envelope
        } else {
            Self::Raw
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Envelope => "envelope",
        }
    }
}

/// The header of an envelope, refused unless every field is one this
/// release writes. `stored` may be the whole value or only its first
/// [`ENVELOPE_HEADER_LEN`] bytes.
pub fn parse_header(stored: &[u8]) -> Result<EnvelopeHeader> {
    ensure!(
        Representation::of(stored) == Representation::Envelope,
        "stored canonical audit bytes are not an envelope"
    );
    ensure!(
        stored.len() >= ENVELOPE_HEADER_LEN,
        "stored canonical audit envelope is truncated: {} bytes, shorter than its {ENVELOPE_HEADER_LEN}-byte header",
        stored.len()
    );
    ensure!(
        stored[4] == ENVELOPE_VERSION,
        "stored canonical audit envelope has version {}, which this release does not read (it reads version {ENVELOPE_VERSION})",
        stored[4]
    );
    let codec = EnvelopeCodec::from_byte(stored[5])?;
    ensure!(
        stored[6..8] == [0, 0],
        "stored canonical audit envelope has reserved bytes set"
    );
    let decoded_len = u64::from_be_bytes(stored[8..16].try_into().expect("eight bytes"));
    ensure!(
        decoded_len > 0,
        "stored canonical audit envelope declares an empty body"
    );
    ensure!(
        decoded_len <= MAX_DECODED_LEN,
        "stored canonical audit envelope declares {decoded_len} bytes, more than the {MAX_DECODED_LEN} an audit body may hold"
    );
    Ok(EnvelopeHeader {
        codec,
        decoded_len,
        digest: stored[16..48].try_into().expect("thirty-two bytes"),
    })
}

/// [`canonical_from_stored`] could not get the memory or the decoder it
/// needed: the value may be sound, so this is not a damaged value. Every
/// other error of [`canonical_from_stored`] is a check of the value itself
/// that it failed.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct DecoderResources(pub(crate) String);

/// The canonical bytes a stored value represents, proved against the row's
/// `expected` digest (lowercase hex). A raw value is returned as it is once
/// its digest matches; an envelope is decoded within its declared length and
/// returned once the result's digest matches both the header and `expected`.
/// Proportional to the body, so it belongs on a blocking thread.
pub fn canonical_from_stored(stored: Vec<u8>, expected: &str) -> Result<Vec<u8>> {
    match Representation::of(&stored) {
        Representation::Raw => {
            ensure!(
                hex::encode(Sha256::digest(&stored)) == expected,
                "stored canonical audit bytes have a digest mismatch"
            );
            Ok(stored)
        }
        Representation::Envelope => decode_envelope(&stored, expected),
    }
}

/// Decode an envelope (see the module documentation for every check).
pub fn decode_envelope(stored: &[u8], expected: &str) -> Result<Vec<u8>> {
    let header = parse_header(stored)?;
    // Refuse an envelope written for another body before spending anything
    // on its stream.
    ensure!(
        header.digest_hex() == expected,
        "stored canonical audit envelope is for another body: its header digest is {}, the row's {expected}",
        header.digest_hex()
    );
    let stream = &stored[ENVELOPE_HEADER_LEN..];
    let decoded_len = usize::try_from(header.decoded_len)?;
    let decoded = match header.codec {
        EnvelopeCodec::Zstd => decode_zstd(stream, decoded_len)?,
    };
    ensure!(
        hex::encode(Sha256::digest(&decoded)) == expected,
        "stored canonical audit envelope decodes to bytes with a digest mismatch"
    );
    Ok(decoded)
}

fn decode_zstd(stream: &[u8], decoded_len: usize) -> Result<Vec<u8>> {
    // Exactly one frame, spanning the whole stream: a second frame or
    // trailing bytes are refused here instead of being decoded or ignored.
    let frame = zstd::zstd_safe::find_frame_compressed_size(stream).map_err(|code| {
        anyhow::anyhow!(
            "stored canonical audit envelope holds no complete zstd frame: {}",
            zstd::zstd_safe::get_error_name(code)
        )
    })?;
    ensure!(
        frame == stream.len(),
        "stored canonical audit envelope has {} bytes after its zstd frame",
        stream.len().saturating_sub(frame)
    );
    match zstd::zstd_safe::get_frame_content_size(stream) {
        Ok(Some(size)) if size == decoded_len as u64 => {}
        Ok(Some(size)) => bail!(
            "stored canonical audit envelope's zstd frame records {size} bytes, its header {decoded_len}"
        ),
        Ok(None) | Err(_) => bail!(
            "stored canonical audit envelope's zstd frame does not record its content size"
        ),
    }
    // One pass into exactly the declared length. zstd never grows the
    // buffer, and in this mode it allocates no window of its own: the frame
    // refers back into this buffer, so a frame that declares a huge window
    // costs nothing more.
    let mut decoded = Vec::new();
    decoded.try_reserve_exact(decoded_len).map_err(|error| {
        DecoderResources(format!(
            "allocating an audit body's declared length: {error}"
        ))
    })?;
    let written = zstd::bulk::Decompressor::new()
        .map_err(|error| DecoderResources(format!("creating a zstd decoder: {error}")))?
        .decompress_to_buffer(stream, &mut decoded)
        .map_err(|error| {
            anyhow::anyhow!("stored canonical audit envelope's zstd frame is corrupt: {error}")
        })?;
    ensure!(
        written == decoded_len && decoded.len() == decoded_len,
        "stored canonical audit envelope decodes to {written} bytes, its header declares {decoded_len}"
    );
    Ok(decoded)
}

/// The smallest power of two at or above `len`, within zstd's bounds here.
fn window_log(len: usize) -> u32 {
    let log = usize::BITS - len.saturating_sub(1).leading_zeros();
    log.clamp(MIN_WINDOW_LOG, MAX_WINDOW_LOG)
}

/// The decoded length an envelope of a body of `len` bytes declares, or why
/// no envelope may hold it: an empty body, or one longer than
/// [`MAX_DECODED_LEN`].
pub fn checked_body_len(len: usize) -> Result<u64> {
    ensure!(len > 0, "an audit body cannot be empty");
    let decoded_len = u64::try_from(len)?;
    ensure!(
        decoded_len <= MAX_DECODED_LEN,
        "an audit body of {decoded_len} bytes is more than the {MAX_DECODED_LEN} an envelope may hold"
    );
    Ok(decoded_len)
}

/// The most bytes an envelope of a body of `len` bytes can take: the header
/// and zstd's own worst case for one frame (`ZSTD_COMPRESSBOUND`), which an
/// incompressible body reaches. An envelope can be larger than its body.
pub fn envelope_bound(len: u64) -> u64 {
    let small = if len < (128 << 10) {
        ((128 << 10) - len) >> 11
    } else {
        0
    };
    ENVELOPE_HEADER_LEN as u64 + len + (len >> 8) + small
}

/// An envelope of `canonical`, not yet decoded again; see
/// [`encode_verified`].
pub fn encode(canonical: &[u8]) -> Result<Vec<u8>> {
    use zstd::zstd_safe::CParameter;
    let decoded_len = checked_body_len(canonical.len())?;
    let header = EnvelopeHeader {
        codec: EnvelopeCodec::Zstd,
        decoded_len,
        digest: Sha256::digest(canonical).into(),
    };
    let mut compressor = zstd::bulk::Compressor::new(ZSTD_LEVEL)?;
    compressor.set_parameter(CParameter::EnableLongDistanceMatching(true))?;
    compressor.set_parameter(CParameter::WindowLog(window_log(canonical.len())))?;
    compressor.set_parameter(CParameter::ContentSizeFlag(true))?;
    compressor.set_parameter(CParameter::ChecksumFlag(false))?;
    let frame = compressor.compress(canonical)?;
    let mut envelope = Vec::with_capacity(ENVELOPE_HEADER_LEN + frame.len());
    envelope.extend_from_slice(&header.to_bytes());
    envelope.extend_from_slice(&frame);
    Ok(envelope)
}

/// [`encode`], then decode the result with the reader's own decoder and
/// require the original bytes back, so nothing is stored that the readers
/// could not serve. While it compresses it holds the body, the compressor's
/// tables (about 75 MB for a 303 MB body at the level and window used here)
/// and the frame; the tables are freed before the check, which holds the
/// body, its envelope and a second, decoded copy of the body, about twice the
/// body.
pub fn encode_verified(canonical: &[u8]) -> Result<Vec<u8>> {
    let envelope = encode(canonical)?;
    let expected = hex::encode(&envelope[16..48]);
    let decoded = decode_envelope(&envelope, &expected).map_err(|error| {
        let what = if error.is::<DecoderResources>() {
            "a new audit envelope could not be checked (no memory or decoder for its decode)"
        } else {
            "a new audit envelope does not decode to the body it was made from"
        };
        error.context(what)
    })?;
    ensure!(
        decoded == canonical,
        "a new audit envelope decodes to other bytes than the body it was made from"
    );
    Ok(envelope)
}

#[cfg(test)]
mod tests;
