//! A point's encoding, without a store.

use dr_store::{
    pack, unpack, Checksum, ChunkRef, DrPit, DrPitFull, HashAlgorithm, ListForm, PitId, PointError,
};
use serde_json::{json, Value};

const MIB: u64 = 1 << 20;
const DR: &str = "a1b2c3d4-0000-4000-8000-000000000001";
const SNAPSHOT: &str = "a1b2c3d4-0000-4000-8000-000000000002";
const REPLICA_SNAPSHOT: &str = "a1b2c3d4-0000-4000-8000-000000000003";

/// A digest of the width `hash` names, every byte `fill`.
fn checksum(hash: HashAlgorithm, fill: u8) -> Checksum {
    match hash {
        HashAlgorithm::Blake3 => Checksum::from([fill; 32]),
        HashAlgorithm::Blake2b512 => Checksum::from([fill; 64]),
    }
}

fn entry(hash: HashAlgorithm, chunk: u64, fill: u8) -> ChunkRef {
    ChunkRef {
        offset: chunk * 4 * MIB,
        checksum: checksum(hash, fill),
    }
}

/// A point of a 64MiB volume in 4MiB chunks, three of which changed.
fn point(hash: HashAlgorithm) -> DrPit {
    let mut point = DrPit::new(
        PitId {
            writer: "east".into(),
            seq: 7,
        },
        DR.parse().unwrap(),
        2,
        64 * MIB,
        4 * MIB,
        SNAPSHOT.parse().unwrap(),
        REPLICA_SNAPSHOT.parse().unwrap(),
    );
    point.allocated = 12 * MIB;
    point.changed = vec![entry(hash, 0, 1), entry(hash, 3, 2), entry(hash, 15, 3)];
    point
}

const HASHES: [HashAlgorithm; 2] = [HashAlgorithm::Blake3, HashAlgorithm::Blake2b512];

#[test]
fn round_trips_in_either_form() {
    for hash in HASHES {
        let point = point(hash);
        for form in [ListForm::Packed, ListForm::Json] {
            let data = point.encode(hash, form).unwrap();
            assert_eq!(
                DrPit::decode(&data, hash).unwrap(),
                point,
                "{hash:?} {form:?}"
            );
        }
    }
}

#[test]
fn an_empty_list_is_a_point() {
    // A cycle in which nothing changed still commits a point.
    let mut point = point(HashAlgorithm::Blake3);
    point.changed.clear();
    let data = point
        .encode(HashAlgorithm::Blake3, ListForm::Packed)
        .unwrap();
    let value: Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(value["changed"], json!(""));
    assert_eq!(DrPit::decode(&data, HashAlgorithm::Blake3).unwrap(), point);
}

#[test]
fn the_header_is_plain_json() {
    let data = point(HashAlgorithm::Blake3)
        .encode(HashAlgorithm::Blake3, ListForm::Packed)
        .unwrap();
    let value: Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(value["id"], json!({"writer": "east", "seq": 7}));
    assert_eq!(value["dr"], json!(DR));
    assert_eq!(value["epoch"], json!(2));
    assert_eq!(value["volume_size"], json!(64 * MIB));
    assert_eq!(value["chunk_size"], json!(4 * MIB));
    assert_eq!(value["allocated"], json!(12 * MIB));
    assert_eq!(value["carried"], json!(0));
    assert_eq!(value["snapshot"], json!(SNAPSHOT));
    assert_eq!(value["replica_snapshot"], json!(REPLICA_SNAPSHOT));
    // The list is a string: packed records, base64'd.
    assert!(value["changed"].is_string());

    let debug = point(HashAlgorithm::Blake3)
        .encode(HashAlgorithm::Blake3, ListForm::Json)
        .unwrap();
    let value: Value = serde_json::from_slice(&debug).unwrap();
    assert_eq!(
        value["changed"][1],
        json!({"offset": 12 * MIB, "checksum": "02".repeat(32)})
    );
}

#[test]
fn records_are_offset_then_digest() {
    // The record size the OEP fixes, per digest width: an 8-byte offset and the digest.
    for (hash, record) in [(HashAlgorithm::Blake3, 40), (HashAlgorithm::Blake2b512, 72)] {
        let entries = point(hash).changed;
        let packed = pack(&entries, hash).unwrap();
        assert_eq!(packed.len(), entries.len() * record, "{hash:?}");
        // The second record: offset little-endian, then the digest.
        let second = &packed[record..2 * record];
        assert_eq!(second[..8], (12 * MIB).to_le_bytes());
        assert!(second[8..].iter().all(|byte| *byte == 2));
        // A chunk-aligned offset starts with a zero byte, which is what lets a raw list
        // be told from a JSON one by its first byte.
        assert_eq!(packed[0], 0);
        assert_eq!(unpack(&packed, hash).unwrap(), entries);
    }
}

#[test]
fn a_partial_record_is_refused() {
    let hash = HashAlgorithm::Blake3;
    let packed = pack(&point(hash).changed, hash).unwrap();
    // Truncated by one byte, or by everything but one record and a bit: never a
    // shorter list.
    for len in [packed.len() - 1, 41, 1] {
        assert_eq!(
            unpack(&packed[..len], hash),
            Err(PointError::Length { len, record: 40 })
        );
    }
    // 120 bytes is three 256-bit records but not a whole number of 512-bit ones.
    assert_eq!(
        unpack(&packed, HashAlgorithm::Blake2b512),
        Err(PointError::Length {
            len: 120,
            record: 72
        })
    );
}

#[test]
fn a_digest_of_another_width_is_refused() {
    let point = point(HashAlgorithm::Blake3);
    let wide = HashAlgorithm::Blake2b512;
    let width = PointError::Width {
        offset: 0,
        expected: 64,
        got: 32,
    };
    assert_eq!(pack(&point.changed, wide), Err(width.clone()));
    assert_eq!(point.encode(wide, ListForm::Packed), Err(width.clone()));
    assert_eq!(point.encode(wide, ListForm::Json), Err(width.clone()));
    // A readable list says its own width, so reading it under another is refused too.
    let debug = point.encode(HashAlgorithm::Blake3, ListForm::Json).unwrap();
    assert_eq!(DrPit::decode(&debug, wide), Err(width));
}

#[test]
fn a_list_out_of_shape_is_refused_both_ways() {
    let hash = HashAlgorithm::Blake3;
    let cases = [
        (
            vec![entry(hash, 3, 1), entry(hash, 0, 2)],
            PointError::Order {
                offset: 0,
                previous: 12 * MIB,
            },
        ),
        (
            vec![entry(hash, 3, 1), entry(hash, 3, 2)],
            PointError::Order {
                offset: 12 * MIB,
                previous: 12 * MIB,
            },
        ),
        (
            vec![ChunkRef {
                offset: 4 * MIB + 512,
                checksum: checksum(hash, 1),
            }],
            PointError::Alignment {
                offset: 4 * MIB + 512,
                chunk_size: 4 * MIB,
            },
        ),
        (
            vec![entry(hash, 16, 1)],
            PointError::Bounds {
                offset: 64 * MIB,
                volume_size: 64 * MIB,
            },
        ),
    ];
    for (changed, error) in cases {
        let mut bad = point(hash);
        bad.changed = changed;
        // A writer cannot write it...
        assert_eq!(bad.encode(hash, ListForm::Packed), Err(error.clone()));
        // ...and a reader handed one anyway refuses it.
        let mut data: Value =
            serde_json::from_slice(&point(hash).encode(hash, ListForm::Packed).unwrap()).unwrap();
        data["changed"] = json!(base64_of(&pack(&bad.changed, hash).unwrap()));
        let data = serde_json::to_vec(&data).unwrap();
        assert_eq!(DrPit::decode(&data, hash), Err(error));
    }

    let mut zero = point(hash);
    zero.chunk_size = 0;
    assert_eq!(
        zero.encode(hash, ListForm::Packed),
        Err(PointError::ChunkSize)
    );
}

#[test]
fn what_is_not_a_point_is_refused() {
    let hash = HashAlgorithm::Blake3;
    let valid: Value =
        serde_json::from_slice(&point(hash).encode(hash, ListForm::Packed).unwrap()).unwrap();

    let mut no_list = valid.clone();
    no_list.as_object_mut().unwrap().remove("changed");
    let mut no_field = valid.clone();
    no_field.as_object_mut().unwrap().remove("volume_size");
    let mut not_base64 = valid.clone();
    not_base64["changed"] = json!("not base64!");
    let mut not_a_list = valid;
    not_a_list["changed"] = json!(7);

    for (case, data) in [
        ("no list", serde_json::to_vec(&no_list).unwrap()),
        ("no field", serde_json::to_vec(&no_field).unwrap()),
        ("not a list", serde_json::to_vec(&not_a_list).unwrap()),
        ("not json", b"{\"id\":".to_vec()),
    ] {
        let error = DrPit::decode(&data, hash).unwrap_err();
        assert!(
            matches!(error, PointError::Header { .. }),
            "{case}: {error}"
        );
    }
    let error = DrPit::decode(&serde_json::to_vec(&not_base64).unwrap(), hash).unwrap_err();
    assert!(matches!(error, PointError::Base64 { .. }), "{error}");
}

#[test]
fn a_field_this_reader_does_not_know_is_ignored() {
    // As for the side documents: a later writer may add one.
    let hash = HashAlgorithm::Blake3;
    let point = point(hash);
    let mut value: Value =
        serde_json::from_slice(&point.encode(hash, ListForm::Packed).unwrap()).unwrap();
    value["later"] = json!({"anything": true});
    let data = serde_json::to_vec(&value).unwrap();
    assert_eq!(DrPit::decode(&data, hash).unwrap(), point);
}

fn base64_of(data: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(data)
}

/// The point after `point`: chunk 3 changed again, chunk 5 for the first time.
fn next(hash: HashAlgorithm) -> (DrPit, DrPitFull) {
    let mut next = point(hash);
    next.id.seq = 8;
    next.changed = vec![entry(hash, 3, 4), entry(hash, 5, 5)];
    let full = DrPitFull::carry(&point(hash).changed, &next.changed);
    next.carried = full.len() as u64;
    (next, full)
}

#[test]
fn a_synthetic_full_point_carries_what_did_not_change() {
    for hash in HASHES {
        let (next, full) = next(hash);
        // Chunk 3's old digest is gone: it changed.
        assert_eq!(full.entries(), [entry(hash, 0, 1), entry(hash, 15, 3)]);
        let layout = next.layout(&full).unwrap();
        assert_eq!(
            layout,
            vec![
                entry(hash, 0, 1),
                entry(hash, 3, 4),
                entry(hash, 5, 5),
                entry(hash, 15, 3)
            ]
        );
        // The point after that carries this one's whole layout, less what changes.
        assert_eq!(
            DrPitFull::carry(&layout, &[entry(hash, 0, 6)]).entries(),
            [entry(hash, 3, 4), entry(hash, 5, 5), entry(hash, 15, 3)]
        );

        for form in [ListForm::Packed, ListForm::Json] {
            let data = full.encode(&next, hash, form).unwrap();
            assert_eq!(
                DrPitFull::decode(&data, &next, hash).unwrap(),
                full,
                "{hash:?} {form:?}"
            );
        }
    }
}

#[test]
fn full_is_its_own_object_of_raw_records() {
    let hash = HashAlgorithm::Blake3;
    let (next, full) = next(hash);
    // The point names how many it carried, and holds none of them.
    let value: Value =
        serde_json::from_slice(&next.encode(hash, ListForm::Packed).unwrap()).unwrap();
    assert_eq!(value["carried"], json!(2));
    assert!(value.get("full").is_none());
    // full is the records themselves: no header and no base64.
    let data = full.encode(&next, hash, ListForm::Packed).unwrap();
    assert_eq!(
        data.as_ref(),
        pack(full.entries(), hash).unwrap().as_slice()
    );
    // Readable, it is an array, told from packed records by its first byte.
    let readable = full.encode(&next, hash, ListForm::Json).unwrap();
    assert_eq!(readable[0], b'[');
    assert_eq!(data[0], 0);
}

#[test]
fn a_full_out_of_shape_is_refused() {
    let hash = HashAlgorithm::Blake3;
    let (next, full) = next(hash);

    let mut short = full.entries().to_vec();
    short.pop();
    let mut unsorted = full.entries().to_vec();
    unsorted.reverse();
    let mut wide = full.entries().to_vec();
    wide[0] = entry(HashAlgorithm::Blake2b512, 0, 1);
    let cases = [
        (
            short,
            PointError::Carried {
                carried: 2,
                full: 1,
            },
        ),
        (
            unsorted,
            PointError::Order {
                offset: 0,
                previous: 60 * MIB,
            },
        ),
        (
            wide,
            PointError::Width {
                offset: 0,
                expected: 32,
                got: 64,
            },
        ),
    ];
    for (bad, error) in cases {
        // A writer cannot write it...
        let data = serde_json::to_vec(&bad).unwrap();
        assert_eq!(
            DrPitFull::from(bad).encode(&next, hash, ListForm::Packed),
            Err(error.clone())
        );
        // ...and a reader handed one anyway refuses it.
        assert_eq!(DrPitFull::decode(&data, &next, hash), Err(error));
    }

    // A full cut short is never read as a shorter list.
    let data = full.encode(&next, hash, ListForm::Packed).unwrap();
    assert_eq!(
        DrPitFull::decode(&data[..40], &next, hash),
        Err(PointError::Carried {
            carried: 2,
            full: 1
        })
    );
    assert_eq!(
        DrPitFull::decode(&data[..41], &next, hash),
        Err(PointError::Length {
            len: 41,
            record: 40
        })
    );
    // An empty full is no full, which a point that carried anything does not have.
    assert_eq!(
        DrPitFull::decode(&[], &next, hash),
        Err(PointError::Carried {
            carried: 2,
            full: 0
        })
    );
    assert!(matches!(
        DrPitFull::decode(b"[{", &next, hash),
        Err(PointError::Full { .. })
    ));

    // Halves naming the same offset: two answers for one chunk.
    let mut overlapping = full.entries().to_vec();
    overlapping.insert(1, entry(hash, 3, 1));
    assert_eq!(
        next.layout(&DrPitFull::from(overlapping)),
        Err(PointError::Overlap { offset: 12 * MIB })
    );
}
