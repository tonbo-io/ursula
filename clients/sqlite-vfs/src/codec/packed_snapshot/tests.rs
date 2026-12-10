#![expect(
    clippy::arithmetic_side_effects,
    reason = "tests compute small byte offsets"
)]

use proptest::prelude::any;
use proptest::prop_assert_eq;
use proptest::proptest;
use ursula_headers::Epoch;
use ursula_headers::Offset;
use ursula_headers::PackId;
use ursula_headers::PackTrailer;

use super::Index;
use super::Segment;
use crate::codec::snapshot::SnapshotFields;
use crate::ids::CommitId;
use crate::ids::Lineage;
use crate::ids::Position;

pub(crate) fn sample(pages: u32) -> Index {
    Index {
        fields: SnapshotFields {
            offset: Offset::from_u64(4242),
            epoch: Epoch::try_from(3).unwrap(),
            last: CommitId {
                lineage: Lineage([0x11; 16]),
                position: Position(5),
            },
        },
        pages,
        segments: (0..super::segment_count(pages))
            .map(|i| Segment {
                pack: 0,
                offset: u64::from(i) * 100,
                length: 100,
                pages: (pages - i * 64).min(64) as u8,
                crc: 0x12345678,
            })
            .collect(),
        packs: PackTrailer::new(vec![PackId::new("p1").unwrap()]).unwrap(),
    }
}

#[test]
fn every_prefix_and_header_bit_is_checked() {
    let bytes = sample(65).encode().unwrap();
    for at in 0..super::PREFIX + super::HEADER {
        for bit in 0..8 {
            let mut damaged = bytes.clone();
            damaged[at] ^= 1 << bit;
            assert!(Index::decode(&damaged).is_err(), "{at}:{bit}");
        }
    }
    for cut in 0..bytes.len() {
        Index::decode(&bytes[..cut]).unwrap_err();
    }
    let mut extra = bytes.clone();
    extra.push(0);
    Index::decode(&extra).unwrap_err();
    assert_eq!(
        crate::codec::snapshot::read_prefix(&bytes[..56])
            .unwrap()
            .0
            .fields,
        sample(65).fields
    );
    crate::codec::snapshot::read_header(&bytes).unwrap_err();
}

fn fix_checksums(bytes: &mut [u8]) {
    let crc = crc32c::crc32c(&bytes[56..]);
    bytes[48..52].copy_from_slice(&crc.to_le_bytes());
    let crc = crc32c::crc32c(&bytes[..52]);
    bytes[52..56].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn malformed_fields_fail_even_with_valid_checksums() {
    let original = sample(65).encode().unwrap();
    for (at, replacement) in [
        (56, 63_u16.to_le_bytes().to_vec()),
        (58, u32::MAX.to_le_bytes().to_vec()),
        (62, 1_u32.to_le_bytes().to_vec()),
        (66, u64::MAX.to_le_bytes().to_vec()),
        (74, 0_u32.to_le_bytes().to_vec()),
        (78, vec![63]),
        (99, vec![2]),
    ] {
        let mut bytes = original.clone();
        bytes[at..at + replacement.len()].copy_from_slice(&replacement);
        fix_checksums(&mut bytes);
        assert!(Index::decode(&bytes).is_err(), "{at}");
    }
    let mut bad = sample(65);
    bad.segments[1].pages = 2;
    bad.encode().unwrap_err();
    bad = sample(65);
    bad.segments.pop();
    bad.encode().unwrap_err();
}

proptest! {
    #[test]
    fn indexes_round_trip(pages in 0..10000_u32, offset in any::<u64>(), crc in any::<u32>(), lineage in any::<[u8;16]>()) {
        let mut index = sample(pages);
        index.fields.offset = Offset::from_u64(offset);
        index.fields.last.lineage = Lineage(lineage);
        for segment in &mut index.segments { segment.crc = crc; }
        prop_assert_eq!(Index::decode(&index.encode().unwrap()).unwrap(), index);
    }
}

#[test]
fn the_reconcile_prefix_refuses_uss3_in_the_012_line() {
    let mut prefix = sample(1).encode().unwrap();
    prefix[..4].copy_from_slice(b"USS3");
    assert!(matches!(
        crate::codec::snapshot::read_prefix(&prefix),
        Err(crate::codec::snapshot::SnapshotError::Magic { .. })
    ));
}
