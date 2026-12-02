use super::*;
use proptest::prelude::*;

/// A body shaped like a canonical audit: one JSON object whose share list
/// repeats a few miners and carries one distinct hash per share, written
/// twice, as `shares` and `reward_manifest.shares` are.
fn body(shares: usize) -> Vec<u8> {
    let mut list = String::new();
    for index in 0..shares {
        if index > 0 {
            list.push(',');
        }
        let hash = hex::encode(Sha256::digest(index.to_le_bytes()));
        list.push_str(&format!(
            r#"{{"share_seq":{},"share_id":"qb1zminer{}.rig:{hash}","miner_id":"qb1zminer{}","share_difficulty":{}}}"#,
            1000 + index,
            index % 7,
            index % 7,
            65536 << (index % 3)
        ));
    }
    format!(
        r#"{{"schema":"qbit.prism.audit-bundle.v1","shares":[{list}],"reward_manifest":{{"shares":[{list}]}}}}"#
    )
    .into_bytes()
}

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn error(result: Result<Vec<u8>>) -> String {
    format!("{:#}", result.expect_err("refused"))
}

#[test]
fn an_envelope_round_trips_and_names_its_body() {
    for shares in [1, 40, 4000] {
        let canonical = body(shares);
        let envelope = encode_verified(&canonical).unwrap();
        assert_eq!(Representation::of(&envelope), Representation::Envelope);
        assert_eq!(Representation::of(&canonical), Representation::Raw);
        let header = parse_header(&envelope).unwrap();
        assert_eq!(header.codec, EnvelopeCodec::Zstd);
        assert_eq!(header.decoded_len, canonical.len() as u64);
        assert_eq!(header.digest_hex(), digest(&canonical));
        assert_eq!(&envelope[..8], b"\0QAB\x01\x01\0\0");
        assert_eq!(
            canonical_from_stored(envelope.clone(), &digest(&canonical)).unwrap(),
            canonical
        );
        // A raw value is returned as it is once its digest matches.
        assert_eq!(
            canonical_from_stored(canonical.clone(), &digest(&canonical)).unwrap(),
            canonical
        );
        if shares == 4000 {
            // The second copy of the window, megabytes after the first, is
            // found: well under the gzip -9 of the same body, whose 32 KiB
            // window sees each share hash twice.
            use std::io::Write as _;
            let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
            gzip.write_all(&canonical).unwrap();
            let gzip = gzip.finish().unwrap();
            assert!(
                envelope.len() * 10 < gzip.len() * 6,
                "envelope {} gzip {} of {}",
                envelope.len(),
                gzip.len(),
                canonical.len()
            );
        }
    }
}

#[test]
fn a_raw_value_keeps_the_readers_digest_refusal() {
    let canonical = body(3);
    let expected = digest(&canonical);
    for stored in [Vec::new(), b"{}".to_vec(), vec![0xff, 0x00, 0x80]] {
        assert_eq!(Representation::of(&stored), Representation::Raw);
        assert_eq!(
            error(canonical_from_stored(stored, &expected)),
            "stored canonical audit bytes have a digest mismatch"
        );
    }
}

#[test]
fn every_truncation_of_the_header_is_refused() {
    let canonical = body(3);
    let envelope = encode(&canonical).unwrap();
    for len in 1..ENVELOPE_HEADER_LEN {
        let message = error(canonical_from_stored(
            envelope[..len].to_vec(),
            &digest(&canonical),
        ));
        assert!(message.contains("truncated"), "{len}: {message}");
    }
}

#[test]
fn every_truncation_of_the_stream_is_refused() {
    let canonical = body(200);
    let envelope = encode(&canonical).unwrap();
    for len in ENVELOPE_HEADER_LEN..envelope.len() {
        let message = error(canonical_from_stored(
            envelope[..len].to_vec(),
            &digest(&canonical),
        ));
        assert!(message.contains("zstd frame"), "{len}: {message}");
    }
}

#[test]
fn header_fields_this_release_does_not_write_are_refused_by_name() {
    let canonical = body(3);
    let expected = digest(&canonical);
    let envelope = encode(&canonical).unwrap();
    let cases: [(usize, u8, &str); 4] = [
        (4, 2, "version 2, which this release does not read"),
        (5, 0, "codec 0, which this release does not know"),
        (5, 2, "codec 2, which this release does not know"),
        (7, 1, "reserved bytes set"),
    ];
    for (offset, value, expected_message) in cases {
        let mut changed = envelope.clone();
        changed[offset] = value;
        let message = error(canonical_from_stored(changed, &expected));
        assert!(message.contains(expected_message), "{message}");
    }
}

#[test]
fn a_declared_length_out_of_range_is_refused_before_any_allocation() {
    let canonical = body(3);
    let expected = digest(&canonical);
    let envelope = encode(&canonical).unwrap();
    for (declared, expected_message) in [
        (0u64, "declares an empty body"),
        (MAX_DECODED_LEN + 1, "more than the 1073741824"),
        (u64::MAX, "more than the 1073741824"),
    ] {
        let mut changed = envelope.clone();
        changed[8..16].copy_from_slice(&declared.to_be_bytes());
        let message = error(canonical_from_stored(changed, &expected));
        assert!(message.contains(expected_message), "{message}");
    }
}

#[test]
fn a_length_the_frame_does_not_record_is_refused() {
    let canonical = body(30);
    let expected = digest(&canonical);
    let envelope = encode(&canonical).unwrap();
    for declared in [canonical.len() as u64 - 1, canonical.len() as u64 + 1] {
        let mut changed = envelope.clone();
        changed[8..16].copy_from_slice(&declared.to_be_bytes());
        let message = error(canonical_from_stored(changed, &expected));
        assert!(message.contains("records"), "{message}");
    }
}

#[test]
fn trailing_bytes_and_a_second_frame_are_refused() {
    let canonical = body(30);
    let expected = digest(&canonical);
    let envelope = encode(&canonical).unwrap();
    let mut trailing = envelope.clone();
    trailing.push(0);
    assert!(error(canonical_from_stored(trailing, &expected)).contains("after its zstd frame"));
    // A second frame that would decode to a much larger body.
    let mut bomb = envelope.clone();
    bomb.extend(zstd::bulk::compress(&vec![b' '; 32 << 20], 1).unwrap());
    assert!(error(canonical_from_stored(bomb, &expected)).contains("after its zstd frame"));
}

#[test]
fn a_frame_without_its_content_size_is_refused() {
    use zstd::zstd_safe::CParameter;
    let canonical = body(30);
    let mut compressor = zstd::bulk::Compressor::new(1).unwrap();
    compressor
        .set_parameter(CParameter::ContentSizeFlag(false))
        .unwrap();
    let frame = compressor.compress(&canonical).unwrap();
    let mut envelope = encode(&canonical).unwrap()[..ENVELOPE_HEADER_LEN].to_vec();
    envelope.extend(frame);
    let message = error(canonical_from_stored(envelope, &digest(&canonical)));
    assert!(
        message.contains("does not record its content size"),
        "{message}"
    );
}

#[test]
fn an_envelope_for_another_body_is_refused() {
    let first = body(30);
    let second = body(31);
    // Its header names another digest: refused before decoding.
    let message = error(canonical_from_stored(
        encode(&second).unwrap(),
        &digest(&first),
    ));
    assert!(message.contains("is for another body"), "{message}");
    // Its header names this row's digest but its stream holds another body
    // of the same length: refused once decoded.
    let mut swapped = second.clone();
    swapped[2] = b'S';
    assert_eq!(swapped.len(), second.len());
    let mut envelope = encode(&swapped).unwrap();
    envelope[16..48].copy_from_slice(&Sha256::digest(&second));
    let message = error(canonical_from_stored(envelope, &digest(&second)));
    assert!(
        message.contains("decodes to bytes with a digest mismatch"),
        "{message}"
    );
}

#[test]
fn a_frame_declaring_a_2_gib_window_is_decoded_into_its_declared_length() {
    // Built by hand, since an encoder that knows the size writes a
    // single-segment frame whose window is the content size: this one sets no
    // single-segment flag and declares a 2^31-byte window in its window
    // descriptor, records its content size, and holds the body in raw blocks.
    let canonical = body(30);
    let mut frame = 0xFD2F_B528u32.to_le_bytes().to_vec();
    // Frame header descriptor: a 4-byte content size, no single segment, no
    // checksum, no dictionary.
    frame.push(0b1000_0000);
    // Window descriptor: exponent 21, mantissa 0, so a window of 2^(10+21).
    frame.push(21 << 3);
    frame.extend(u32::try_from(canonical.len()).unwrap().to_le_bytes());
    let blocks: Vec<&[u8]> = canonical.chunks(128 << 10).collect();
    for (index, block) in blocks.iter().enumerate() {
        let last = u32::from(index + 1 == blocks.len());
        frame.extend(&((u32::try_from(block.len()).unwrap() << 3) | last).to_le_bytes()[..3]);
        frame.extend(*block);
    }
    // What the header declares, read back: no single segment, and the
    // window descriptor for 2^31 bytes.
    assert_eq!(frame[4] & 0b0010_0000, 0, "single-segment flag set");
    assert_eq!(1u64 << (10 + (frame[5] >> 3)), 1 << 31);
    let mut envelope = encode(&canonical).unwrap()[..ENVELOPE_HEADER_LEN].to_vec();
    envelope.extend(frame);
    // Decoded in one pass into the declared length, never into a
    // window-sized buffer of its own.
    assert_eq!(
        canonical_from_stored(envelope, &digest(&canonical)).unwrap(),
        canonical
    );
}

#[test]
fn the_window_spans_the_body() {
    assert_eq!(window_log(1), MIN_WINDOW_LOG);
    assert_eq!(window_log(1024), 10);
    assert_eq!(window_log(1025), 11);
    assert_eq!(window_log(16 << 20), 24);
    assert_eq!(window_log((16 << 20) + 1), 25);
    assert_eq!(window_log(1 << 30), MAX_WINDOW_LOG);
    assert_eq!(window_log(usize::MAX), MAX_WINDOW_LOG);
}

#[test]
fn encode_refuses_empty_and_oversized_bodies() {
    assert!(encode(&[]).is_err());
    // The check `encode` makes first, on lengths alone: nothing that large
    // is allocated.
    assert_eq!(checked_body_len(1).unwrap(), 1);
    let largest = usize::try_from(MAX_DECODED_LEN).unwrap();
    assert_eq!(checked_body_len(largest).unwrap(), MAX_DECODED_LEN);
    assert!(checked_body_len(0).is_err());
    let message = format!("{:#}", checked_body_len(largest + 1).unwrap_err());
    assert!(message.contains("more than the 1073741824"), "{message}");
}

#[test]
fn an_envelope_never_exceeds_its_bound() {
    use rand::RngCore;
    let mut rng = rand::thread_rng();
    for len in [1usize, 47, 1000, 128 << 10, (128 << 10) + 1, 700_000] {
        // Random bytes: incompressible, so the envelope is at its largest.
        let mut body = vec![0u8; len];
        rng.fill_bytes(&mut body);
        let envelope = encode(&body).unwrap();
        assert!(
            envelope.len() as u64 <= envelope_bound(len as u64),
            "{len}: {} > {}",
            envelope.len(),
            envelope_bound(len as u64)
        );
        assert!(envelope.len() > len, "{len}: an incompressible body grows");
    }
}

#[test]
fn the_codec_setting_refuses_a_value_that_is_not_unicode() {
    use std::env::VarError;
    assert_eq!(
        AuditBodyCodec::from_env_value(Err(VarError::NotPresent)).unwrap(),
        AuditBodyCodec::Raw
    );
    for blank in ["", "  ", "\t"] {
        assert_eq!(
            AuditBodyCodec::from_env_value(Ok(blank.to_owned())).unwrap(),
            AuditBodyCodec::Raw
        );
    }
    assert_eq!(
        AuditBodyCodec::from_env_value(Ok("zstd".to_owned())).unwrap(),
        AuditBodyCodec::Zstd
    );
    assert!(AuditBodyCodec::from_env_value(Ok(" zstd".to_owned())).is_err());
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        let stray = std::ffi::OsString::from_vec(b"zstd\xff".to_vec());
        let message = format!(
            "{:#}",
            AuditBodyCodec::from_env_value(Err(VarError::NotUnicode(stray))).unwrap_err()
        );
        assert!(message.contains("not valid Unicode"), "{message}");
    }
}

#[test]
fn the_codec_setting_names_its_values() {
    assert_eq!(AuditBodyCodec::parse("raw").unwrap(), AuditBodyCodec::Raw);
    assert_eq!(AuditBodyCodec::parse("zstd").unwrap(), AuditBodyCodec::Zstd);
    assert_eq!(AuditBodyCodec::default(), AuditBodyCodec::Raw);
    for refused in ["", "ZSTD", "gzip", "lz4", "zstd "] {
        let message = format!("{:#}", AuditBodyCodec::parse(refused).unwrap_err());
        assert!(
            message.contains("PRISM_AUDIT_BODY_CODEC must be raw or zstd"),
            "{message}"
        );
    }
    let canonical = body(3);
    assert_eq!(
        AuditBodyCodec::Raw.store(canonical.clone()).unwrap(),
        canonical
    );
    let stored = AuditBodyCodec::Zstd.store(canonical.clone()).unwrap();
    assert_eq!(Representation::of(&stored), Representation::Envelope);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// No change to a valid envelope makes the reader return other bytes:
    /// it returns the original body or refuses.
    #[test]
    fn a_damaged_envelope_never_decodes_to_other_bytes(
        shares in 1usize..120,
        flips in proptest::collection::vec((any::<prop::sample::Index>(), any::<u8>()), 0..4),
        cut in proptest::option::of(any::<prop::sample::Index>()),
        tail in proptest::collection::vec(any::<u8>(), 0..8),
    ) {
        let canonical = body(shares);
        let expected = digest(&canonical);
        let mut damaged = encode(&canonical).unwrap();
        for (at, value) in flips {
            let index = at.index(damaged.len());
            damaged[index] ^= value;
        }
        if let Some(cut) = cut {
            let len = cut.index(damaged.len() + 1);
            damaged.truncate(len);
        }
        damaged.extend(tail);
        if let Ok(decoded) = canonical_from_stored(damaged, &expected) {
            prop_assert_eq!(decoded, canonical);
        }
    }

    /// Arbitrary bytes behind a valid magic never decode, and never panic.
    #[test]
    fn arbitrary_bytes_behind_the_magic_are_refused(
        rest in proptest::collection::vec(any::<u8>(), 0..512),
    ) {
        let mut stored = ENVELOPE_MAGIC.to_vec();
        stored.extend(rest);
        prop_assert!(canonical_from_stored(stored, &"00".repeat(32)).is_err());
    }
}
