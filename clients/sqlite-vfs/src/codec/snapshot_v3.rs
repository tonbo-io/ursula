//! `USS3` snapshot bodies, which the 0.11 extension published: one body holding the database's
//! whole image at a frame boundary of the stream. A 0.12 open reads one as a whole, non-sparse
//! generation, so a database restored from a 0.11 backup opens on 0.12. The extension never
//! writes one: its next snapshot of the database is a `USS4` index.
//!
//! ```text
//! "USS3" | u64 W | u64 epoch | [16] lineage | u64 position | u32 pages | u32 crc32c(image)
//!        | u32 crc32c(header) | zstd(image)
//! ```
//!
//! The 56-byte header has the layout of a `USS4` prefix ([`super::snapshot`]) with its own magic,
//! and its `crc` is the image's checksum. The zstd frame declares its content size and carries a
//! content checksum. Bodies stream from files: [`check_file`] reads the body once for its digest
//! and [`read_image`] decompresses into a writer, so neither holds the image in memory.

use std::io;
use std::io::Read;
use std::io::Write;

use ursula_headers::Offset;
use ursula_headers::SnapshotDigest;

use super::snapshot::SnapshotError;
use super::snapshot::SnapshotHeader;

/// The magic of a `USS3` body.
pub const MAGIC: &[u8; 4] = b"USS3";
/// Enough of a zstd frame to read its declared content size (`ZSTD_FRAMEHEADERSIZE_MAX`).
const ZSTD_FRAME_HEADER_MAX: usize = 18;
const CHUNK: usize = 64 * 1024;

/// Why a `USS3` body does not install.
#[derive(Debug, thiserror::Error)]
pub enum Uss3Error {
    #[error(transparent)]
    Header(#[from] SnapshotError),
    #[error("{pages} pages, but the compressed image declares {found:?} bytes")]
    PageCount { pages: u32, found: Option<u64> },
    #[error("an image of {found} bytes, {expected} expected")]
    ImageLength { expected: u64, found: u64 },
    #[error("image checksum {found:#010x}, expected {expected:#010x}")]
    Checksum { expected: u32, found: u32 },
    #[error("read the body: {0}")]
    Read(#[source] io::Error),
    #[error("write the image: {0}")]
    Write(#[source] io::Error),
    #[error("zstd: {0}")]
    Zstd(#[source] io::Error),
    #[error("the body's digest is {found}, the stream names {expected}")]
    Digest {
        expected: SnapshotDigest,
        found: SnapshotDigest,
    },
    #[error("the body is of offset {found}, the stream names {expected}")]
    Offset { expected: Offset, found: Offset },
}

/// Checks a `USS3` body before anything uses it, streamed from `body` so it is never in memory
/// whole: its digest under `content_type`, computed as it is read, against the `digest` the stream
/// names, its header's checksum, and the offset the header names against the stream's `offset`.
/// Returns the header and where the compressed image starts; [`read_image`] checks the image's
/// checksum as it decompresses it.
pub fn check_file(
    content_type: &str,
    body: &mut impl Read,
    offset: Offset,
    digest: &SnapshotDigest,
) -> Result<(SnapshotHeader, usize), Uss3Error> {
    let mut digester = super::digest::SnapshotDigester::new(content_type);
    let mut head = Vec::with_capacity(super::snapshot::HEADER);
    let mut buf = vec![0u8; CHUNK];
    loop {
        let n = match body.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(Uss3Error::Read(e)),
        };
        let chunk = buf.get(..n).unwrap_or_default();
        digester.update(chunk);
        let want = super::snapshot::HEADER
            .saturating_sub(head.len())
            .min(chunk.len());
        head.extend_from_slice(chunk.get(..want).unwrap_or_default());
    }
    let found = digester.finalize();
    if found != *digest {
        return Err(Uss3Error::Digest {
            expected: *digest,
            found,
        });
    }
    let (header, at) = super::snapshot::read_prefix_of(&head, MAGIC)?;
    if header.fields.offset != offset {
        return Err(Uss3Error::Offset {
            expected: offset,
            found: header.fields.offset,
        });
    }
    Ok((header, at))
}

/// Decompresses the image of a body whose header is `header` from `compressed` into `out`. The
/// compressed image must declare the header's page count before anything is decompressed, so a
/// damaged count fails before any write, and the image must match its checksum.
pub fn read_image(
    header: &SnapshotHeader,
    compressed: &mut impl Read,
    out: &mut impl Write,
) -> Result<(), Uss3Error> {
    let mut head = [0u8; ZSTD_FRAME_HEADER_MAX];
    let mut filled = 0;
    while let Some(rest) = head.get_mut(filled..).filter(|r| !r.is_empty()) {
        match compressed.read(rest) {
            Ok(0) => break,
            Ok(n) => filled = filled.saturating_add(n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(Uss3Error::Read(e)),
        }
    }
    let head = head.get(..filled).unwrap_or_default();
    let expected = u64::from(header.pages).saturating_mul(super::PAGE as u64);
    let found = zstd::zstd_safe::get_frame_content_size(head).ok().flatten();
    if found != Some(expected) {
        return Err(Uss3Error::PageCount {
            pages: header.pages,
            found,
        });
    }
    let mut z =
        zstd::stream::read::Decoder::new(head.chain(compressed)).map_err(Uss3Error::Zstd)?;
    z.window_log_max(super::frame::ZSTD_WINDOW_LOG_MAX)
        .map_err(Uss3Error::Zstd)?;
    // One byte past the image is read to tell a longer image from an exact one.
    let mut from = (&mut z).take(expected.saturating_add(1));
    let mut buf = vec![0u8; CHUNK];
    let (mut len, mut crc) = (0u64, 0u32);
    loop {
        let n = match from.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(Uss3Error::Zstd(e)),
        };
        let chunk = buf.get(..n).unwrap_or_default();
        crc = crc32c::crc32c_append(crc, chunk);
        len = len.saturating_add(n as u64);
        out.write_all(chunk).map_err(Uss3Error::Write)?;
    }
    if len != expected {
        return Err(Uss3Error::ImageLength {
            expected,
            found: len,
        });
    }
    if crc != header.crc {
        return Err(Uss3Error::Checksum {
            expected: header.crc,
            found: crc,
        });
    }
    Ok(())
}

/// The body 0.11's `codec::snapshot::write_body` wrote for `image`, whole pages: its header, then
/// the image compressed at level 3 with its content size and a content checksum. Only tests and the
/// model server's 0.11 restore (`/__model/uss3`) write `USS3`.
#[cfg(any(test, feature = "model"))]
pub(crate) fn encode_body(
    fields: &super::snapshot::SnapshotFields,
    image: &[u8],
) -> io::Result<Vec<u8>> {
    let invalid = |why: &str| io::Error::new(io::ErrorKind::InvalidInput, why.to_owned());
    if image.len().checked_rem(super::PAGE) != Some(0) {
        return Err(invalid("an image of whole pages"));
    }
    let pages = image
        .len()
        .checked_div(super::PAGE)
        .and_then(|pages| u32::try_from(pages).ok())
        .ok_or_else(|| invalid("too many pages"))?;
    let len = u64::try_from(image.len()).map_err(|_overflow| invalid("too many pages"))?;
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&fields.offset.get().to_le_bytes());
    out.extend_from_slice(&fields.epoch.get().to_le_bytes());
    out.extend_from_slice(&fields.last.lineage.0);
    out.extend_from_slice(&fields.last.position.0.to_le_bytes());
    out.extend_from_slice(&pages.to_le_bytes());
    out.extend_from_slice(&crc32c::crc32c(image).to_le_bytes());
    let crc = crc32c::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    let mut z = zstd::stream::write::Encoder::new(&mut out, 3)?;
    z.include_contentsize(true)?;
    z.include_checksum(true)?;
    z.set_pledged_src_size(Some(len))?;
    z.write_all(image)?;
    z.finish()?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use ursula_headers::Epoch;
    use ursula_headers::Offset;

    use super::Uss3Error;
    use super::check_file;
    use super::encode_body;
    use super::read_image;
    use crate::codec::digest::SnapshotDigester;
    use crate::codec::frame::CONTENT_TYPE;
    use crate::codec::snapshot::SnapshotError;
    use crate::codec::snapshot::SnapshotFields;
    use crate::codec::snapshot::read_any_prefix;
    use crate::codec::snapshot::read_prefix;
    use crate::ids::CommitId;
    use crate::ids::Lineage;
    use crate::ids::Position;

    fn fields() -> SnapshotFields {
        SnapshotFields {
            offset: Offset::from_u64(4242),
            epoch: Epoch::try_from(3u64).unwrap(),
            last: CommitId {
                lineage: Lineage([7; 16]),
                position: Position(9),
            },
        }
    }

    fn image() -> Vec<u8> {
        (0..3 * crate::codec::PAGE)
            .map(|i| (i % 251) as u8)
            .collect()
    }

    /// A 0.11 `USS3` body is read whole: its digest and offset are checked as it streams, its
    /// image decompresses byte for byte, and the `410` rule reads its header as it reads a
    /// `USS4` prefix. An index parser never takes it for a `USS4` index.
    #[test]
    fn a_0_11_body_checks_and_decompresses_whole() {
        let body = encode_body(&fields(), &image()).unwrap();
        let mut digester = SnapshotDigester::new(CONTENT_TYPE);
        digester.update(&body);
        let digest = digester.finalize();

        let (header, at) =
            check_file(CONTENT_TYPE, &mut body.as_slice(), fields().offset, &digest).unwrap();
        assert_eq!(header.fields, fields());
        assert_eq!(header.pages, 3);
        let mut out = Vec::new();
        read_image(&header, &mut &body[at..], &mut out).unwrap();
        assert_eq!(out, image());

        let (prefix, _) = read_any_prefix(&body).unwrap();
        assert_eq!(prefix.fields, fields());
        assert!(matches!(
            read_prefix(&body),
            Err(SnapshotError::Magic { .. })
        ));

        let mut other = digester.clone();
        other.update(b"x");
        assert!(matches!(
            check_file(
                CONTENT_TYPE,
                &mut body.as_slice(),
                fields().offset,
                &other.finalize()
            ),
            Err(Uss3Error::Digest { .. })
        ));
        assert!(matches!(
            check_file(
                CONTENT_TYPE,
                &mut body.as_slice(),
                Offset::from_u64(1),
                &digest
            ),
            Err(Uss3Error::Offset { .. })
        ));
        let mut damaged = body.clone();
        let last = damaged.len() - 1;
        damaged[last] ^= 0xff;
        let (header, at) = crate::codec::snapshot::read_prefix_of(&damaged, super::MAGIC).unwrap();
        assert!(read_image(&header, &mut &damaged[at..], &mut Vec::new()).is_err());
    }
}
