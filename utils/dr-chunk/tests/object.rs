//! How a chunk is named and stored.

use bytes::Bytes;
use dr_chunk::{decode, encode, Checksum, ChunkError, Codec, HashAlgorithm, Header};

const HASH: HashAlgorithm = HashAlgorithm::Blake3;

/// A chunk's worth of something that is not all one byte.
fn chunk(size: usize) -> Bytes {
    (0..size).map(|i| (i * 7 % 251) as u8).collect()
}

#[test]
fn a_chunk_is_named_by_blake3_over_its_contents() {
    // The reference implementation's digest of nothing.
    let empty = "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262";
    assert_eq!(Checksum::of(HASH, b"").unwrap().to_string(), empty);
    assert_eq!(HASH.width(), 32);

    // Un-truncated: all 256 bits, as 64 lowercase hex digits.
    let name = Checksum::of(HASH, &chunk(4 << 20)).unwrap();
    assert_eq!(name.digest().len(), HASH.width());
    assert_eq!(name.to_string().parse::<Checksum>(), Ok(name));
}

#[test]
fn the_name_is_over_the_plaintext() {
    let plain = chunk(1 << 20);
    let encoded = encode(plain.clone(), HASH, Codec::None).unwrap();

    // Not over the stored object, which carries a header the contents do not.
    assert_eq!(encoded.checksum(), Checksum::of(HASH, &plain).unwrap());
    assert_ne!(
        encoded.checksum(),
        Checksum::of(HASH, &encoded.to_bytes()).unwrap()
    );
}

#[test]
fn a_chunk_is_stored_behind_its_header() {
    let plain = chunk(4 << 20);
    let encoded = encode(plain.clone(), HASH, Codec::None).unwrap();
    let object = encoded.to_bytes();

    // Literally, since the movers and any in-engine copier have to agree on it.
    let mut header = b"DRCK\x01\x00".to_vec();
    header.extend_from_slice(&(4u64 << 20).to_le_bytes());
    assert_eq!(&object[..Header::LEN], header);
    assert_eq!(&object[Header::LEN..], plain);
    assert_eq!(encoded.size(), Header::LEN + plain.len());
    assert_eq!(
        Header::parse(&object),
        Ok(Header {
            codec: Codec::None,
            plain_len: 4 << 20,
        })
    );

    // In two parts it is the same object, without the payload copied.
    let [head, payload] = encoded.clone().into_parts();
    assert_eq!([&head[..], &payload[..]].concat(), object);
    assert_eq!(payload.as_ptr(), plain.as_ptr());
}

#[test]
fn a_chunk_round_trips() {
    for size in [0, 1, 4096, 4 << 20] {
        let plain = chunk(size);
        let encoded = encode(plain.clone(), HASH, Codec::None).unwrap();
        let name = encoded.checksum();
        assert_eq!(decode(encoded.to_bytes(), &name, HASH), Ok(plain));
    }
}

#[test]
fn an_object_not_of_this_shape_is_refused() {
    let plain = chunk(4096);
    let encoded = encode(plain, HASH, Codec::None).unwrap();
    let name = encoded.checksum();
    let object = encoded.to_bytes();
    let with = |at: usize, byte: u8| {
        let mut object = object.to_vec();
        object[at] = byte;
        Bytes::from(object)
    };

    assert_eq!(
        decode(object.slice(..Header::LEN - 1), &name, HASH),
        Err(ChunkError::Short {
            len: Header::LEN - 1
        })
    );
    assert_eq!(
        decode(with(0, b'X'), &name, HASH),
        Err(ChunkError::Magic {
            got: [b'X', Header::MAGIC[1], Header::MAGIC[2], Header::MAGIC[3]]
        })
    );
    assert_eq!(
        decode(with(4, Header::VERSION + 1), &name, HASH),
        Err(ChunkError::Version {
            version: Header::VERSION + 1
        })
    );
    assert_eq!(
        decode(with(5, 1), &name, HASH),
        Err(ChunkError::Codec { codec: 1 })
    );
}

#[test]
fn an_object_not_holding_its_chunk_is_refused() {
    let plain = chunk(4096);
    let encoded = encode(plain, HASH, Codec::None).unwrap();
    let name = encoded.checksum();
    let object = encoded.to_bytes();

    // Truncated in transfer: the header says how much there should be.
    assert_eq!(
        decode(object.slice(..object.len() - 1), &name, HASH),
        Err(ChunkError::Length {
            plain_len: 4096,
            len: 4095
        })
    );

    // Corrupted in the store: the name says what it should be.
    let mut rotten = object.to_vec();
    *rotten.last_mut().unwrap() ^= 1;
    let got = Checksum::of(HASH, &rotten[Header::LEN..]).unwrap();
    assert_eq!(
        decode(rotten.into(), &name, HASH),
        Err(ChunkError::Mismatch { name, got })
    );

    // Whole, but stored under another chunk's name.
    let other = Checksum::of(HASH, b"other").unwrap();
    assert_eq!(
        decode(object, &other, HASH),
        Err(ChunkError::Mismatch {
            name: other,
            got: name
        })
    );
}

#[test]
fn a_hash_nothing_implements_is_refused() {
    let hash = HashAlgorithm::Blake2b512;
    assert_eq!(hash.width(), 64);
    let unhashable = Err(ChunkError::Unhashable { hash });

    assert_eq!(Checksum::of(hash, b"").map(|_| ()), unhashable);
    assert_eq!(
        encode(chunk(4096), hash, Codec::None).map(|_| ()),
        unhashable
    );
    let encoded = encode(chunk(4096), HASH, Codec::None).unwrap();
    let name = encoded.checksum();
    assert_eq!(
        decode(encoded.to_bytes(), &name, hash).map(|_| ()),
        unhashable
    );
}

#[test]
fn the_hash_serializes_as_the_config_names_it() {
    let names = [
        (HashAlgorithm::Blake3, "\"blake3\""),
        (HashAlgorithm::Blake2b512, "\"blake2b512\""),
    ];
    for (hash, name) in names {
        assert_eq!(serde_json::to_string(&hash).unwrap(), name);
        assert_eq!(serde_json::from_str::<HashAlgorithm>(name).unwrap(), hash);
    }
}
