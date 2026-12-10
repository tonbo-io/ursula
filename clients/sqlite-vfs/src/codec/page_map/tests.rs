#![expect(
    clippy::arithmetic_side_effects,
    reason = "tests compute small bitmap and field offsets"
)]

use proptest::prelude::any;
use proptest::prop_assert_eq;
use proptest::proptest;
use ursula_headers::Incarnation;
use ursula_headers::Offset;
use ursula_headers::SnapshotDigest;
use ursula_headers::SnapshotRef;

use super::PageMap;
use super::Reference;
use crate::ids::GenId;
use crate::ids::Lineage;
use crate::ids::Position;

pub(crate) fn sample(pages: u32, reference: bool) -> PageMap {
    let mut present = vec![0xff; pages.div_ceil(8) as usize];
    if pages % 8 != 0 {
        *present.last_mut().unwrap() = (1 << (pages % 8)) - 1;
    }
    PageMap {
        lineage: Lineage([0x11; 16]),
        base: SnapshotRef {
            offset: Offset::from_u64(100),
            digest: SnapshotDigest::from_bytes([0x22; 32]),
        },
        reference: reference.then_some(Reference {
            snapshot: SnapshotRef {
                offset: Offset::from_u64(200),
                digest: SnapshotDigest::from_bytes([0x33; 32]),
            },
            token: Incarnation::try_from(4_503_599_627_370_497).unwrap(),
            position: Position(7),
        }),
        pages,
        fetch_limit: pages,
        present,
        last_written: vec![Position(9); super::segment_count(pages) as usize],
    }
}

#[test]
fn every_header_and_body_bit_is_checked() {
    let bytes = sample(65, true).encode().unwrap();
    for at in 0..bytes.len() {
        for bit in 0..8 {
            let mut damaged = bytes.clone();
            damaged[at] ^= 1 << bit;
            assert!(PageMap::decode(&damaged).is_err(), "{at}:{bit}");
        }
    }
    for cut in 0..bytes.len() {
        assert!(PageMap::decode(&bytes[..cut]).is_err());
    }
    let mut extra = bytes;
    extra.push(0);
    assert!(PageMap::decode(&extra).is_err());
}

#[test]
fn invalid_counts_flags_and_padding_are_refused() {
    let original = sample(65, true).encode().unwrap();
    for (at, replacement) in [
        (60, vec![2]),
        (101, vec![0; 8]),
        (117, u32::MAX.to_le_bytes().to_vec()),
        (121, 66_u32.to_le_bytes().to_vec()),
    ] {
        let mut bytes = original.clone();
        bytes[at..at + replacement.len()].copy_from_slice(&replacement);
        let crc = crc32c::crc32c(&bytes[..125]);
        bytes[125..129].copy_from_slice(&crc.to_le_bytes());
        assert!(PageMap::decode(&bytes).is_err(), "{at}");
    }
    let mut map = sample(65, false);
    map.present[8] = 3;
    assert!(map.encode().is_err());
    map = sample(65, false);
    map.fetch_limit = 64;
    map.present[8] = 0;
    assert!(map.encode().is_err());
    map = sample(65, false);
    map.last_written.pop();
    assert!(map.encode().is_err());
    let mut bytes = sample(65, false).encode().unwrap();
    bytes[61] = 1;
    let crc = crc32c::crc32c(&bytes[..125]);
    bytes[125..129].copy_from_slice(&crc.to_le_bytes());
    assert!(PageMap::decode(&bytes).is_err());
}

#[test]
fn atomic_replace_publishes_the_whole_map() {
    let dir = std::env::temp_dir().join(format!("ursula-upm-{}", GenId::random().unwrap().hex()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("db-upm");
    let first = sample(65, true);
    first.write_atomic(&path).unwrap();
    let second = sample(1, false);
    second.write_atomic(&path).unwrap();
    assert_eq!(
        PageMap::decode(&std::fs::read(&path).unwrap()).unwrap(),
        second
    );
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
    let mut invalid = sample(1, false);
    invalid.fetch_limit = 2;
    assert!(invalid.write_atomic(&path).is_err());
    assert_eq!(
        PageMap::decode(&std::fs::read(&path).unwrap()).unwrap(),
        second
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

proptest! {
    #[test]
    fn maps_round_trip(pages in 0..10000_u32, reference in any::<bool>(), lineage in any::<[u8;16]>(), positions in any::<u64>()) {
        let mut map = sample(pages, reference);
        map.lineage = Lineage(lineage);
        map.last_written.fill(Position(positions));
        prop_assert_eq!(PageMap::decode(&map.encode().unwrap()).unwrap(), map);
    }
}
