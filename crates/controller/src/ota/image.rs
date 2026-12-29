//! The Matter firmware image file: its header, and whether the file is intact.
//!
//! Layout (Matter Core spec, "OTA Software Image File Format"): file identifier
//! (4 bytes), total size (8), header size (4), a TLV header and the payload; all
//! little-endian. rs-matter can read this too, but it is only available to
//! `crates/stack`, and images are checked here, before the stack hears of them.

use std::fs::File;
use std::io::{self, Read as _};
use std::path::Path;

use sha2::{Digest, Sha256, Sha384, Sha512};

const FILE_IDENTIFIER: u32 = 0x1BEE_F11E;
const PREFIX_LEN: usize = 16;
/// Any valid header is a fraction of this; the size field in the file is not to
/// be trusted with an allocation.
const MAX_HEADER_LEN: usize = 4096;
/// What a BDX file designator plus rs-matter's provider can carry.
const MAX_VERSION_STRING_LEN: usize = 64;

/// What an image's header says about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageInfo {
    pub vid: u16,
    pub pid: u16,
    pub version: u32,
    pub version_string: String,
    pub min_applicable: Option<u32>,
    pub max_applicable: Option<u32>,
    pub release_notes_url: Option<String>,
}

impl ImageInfo {
    /// Whether a device that runs `current` can go to this version directly.
    pub fn is_update_for(&self, current: u32) -> bool {
        self.version > current
            && self.min_applicable.is_none_or(|min| current >= min)
            && self.max_applicable.is_none_or(|max| current <= max)
    }
}

/// The digests of the IANA registry that images and the ledger use in practice.
pub enum Hasher {
    Sha256(Sha256),
    Sha384(Sha384),
    Sha512(Sha512),
}

impl Hasher {
    pub fn new(iana_id: u64) -> Result<Self, String> {
        match iana_id {
            1 => Ok(Self::Sha256(Sha256::new())),
            7 => Ok(Self::Sha384(Sha384::new())),
            8 => Ok(Self::Sha512(Sha512::new())),
            other => Err(format!("unsupported checksum type {other}")),
        }
    }
    pub fn update(&mut self, data: &[u8]) {
        match self {
            Self::Sha256(h) => h.update(data),
            Self::Sha384(h) => h.update(data),
            Self::Sha512(h) => h.update(data),
        }
    }
    pub fn finish(self) -> Vec<u8> {
        match self {
            Self::Sha256(h) => h.finalize().to_vec(),
            Self::Sha384(h) => h.finalize().to_vec(),
            Self::Sha512(h) => h.finalize().to_vec(),
        }
    }
}

/// Feeds the rest of `file` to `hasher`; returns the digest and the length.
pub fn hash_rest(file: &mut File, mut hasher: Hasher) -> io::Result<(Vec<u8>, u64)> {
    let mut buf = vec![0; 64 * 1024];
    let mut len = 0;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 { return Ok((hasher.finish(), len)); }
        hasher.update(&buf[..n]);
        len += n as u64;
    }
}

/// Reads the whole file and checks it against its own header. Blocking.
pub fn verify(path: &Path) -> Result<ImageInfo, String> {
    let io_err = |e: io::Error| format!("cannot read the image: {e}");
    let mut file = File::open(path).map_err(io_err)?;
    let (header, offset, total_size) = read_header(&mut file)?;
    let (digest, len) = hash_rest(&mut file, Hasher::new(header.digest_type)?).map_err(io_err)?;
    if len != header.payload_size || offset + len != total_size {
        return Err("the image is not as long as its header says".into());
    }
    if digest != header.digest {
        return Err("the image is damaged: its digest does not match its header".into());
    }
    Ok(header.info)
}

/// Only the header, for a file that was verified when it was stored. Blocking.
pub fn read_info(path: &Path) -> Result<ImageInfo, String> {
    let mut file = File::open(path).map_err(|e| format!("cannot read the image: {e}"))?;
    Ok(read_header(&mut file)?.0.info)
}

struct Header {
    info: ImageInfo,
    payload_size: u64,
    digest_type: u64,
    digest: Vec<u8>,
}

/// The header, where the payload starts, and the total size from the prefix.
fn read_header(file: &mut File) -> Result<(Header, u64, u64), String> {
    let not_an_image = || "this is not a Matter firmware image".to_string();
    let mut prefix = [0; PREFIX_LEN];
    file.read_exact(&mut prefix).map_err(|_| not_an_image())?;
    if le(&prefix[..4]) != u64::from(FILE_IDENTIFIER) {
        return Err(not_an_image());
    }
    let header_len = le(&prefix[12..]) as usize;
    if header_len > MAX_HEADER_LEN {
        return Err("the image header is too large".into());
    }
    let mut tlv = vec![0; header_len];
    file.read_exact(&mut tlv).map_err(|_| not_an_image())?;
    let header = parse_header(&tlv).ok_or("the image header is malformed")?;
    Ok((header, (PREFIX_LEN + header_len) as u64, le(&prefix[4..12])))
}

fn le(bytes: &[u8]) -> u64 {
    bytes.iter().rev().fold(0, |n, &b| n << 8 | u64::from(b))
}

/// The header is one anonymous structure of context-tagged, unnested elements.
fn parse_header(tlv: &[u8]) -> Option<Header> {
    const STRUCT: u8 = 0x15;
    const END: u8 = 0x18;
    let mut rest = tlv.strip_prefix(&[STRUCT])?;
    let mut numbers = [None::<u64>; 256];
    let mut strings = std::collections::HashMap::<u8, &[u8]>::new();
    while *rest.first()? != END {
        let (&[control, tag], after) = rest.split_first_chunk::<2>()?;
        // Context-specific tag, the only form allowed here.
        if control >> 5 != 1 { return None; }
        let kind = control & 0x1f;
        let width = 1usize << (kind & 3);
        rest = match kind {
            // Unsigned integers of 1, 2, 4 and 8 bytes.
            0x04..=0x07 => {
                let (n, after) = after.split_at_checked(width)?;
                numbers[usize::from(tag)] = Some(le(n));
                after
            }
            // UTF-8 and octet strings, with a length of 1, 2, 4 or 8 bytes.
            0x0c..=0x13 => {
                let (len, after) = after.split_at_checked(width)?;
                let (s, after) = after.split_at_checked(usize::try_from(le(len)).ok()?)?;
                strings.insert(tag, s);
                after
            }
            _ => return None,
        };
    }
    let text = |tag: u8| strings.get(&tag).and_then(|s| String::from_utf8(s.to_vec()).ok());
    let version_string = text(3).filter(|s| (1..=MAX_VERSION_STRING_LEN).contains(&s.len()))?;
    // An optional number that is there but out of range is malformed, not absent.
    let optional = |tag: usize| match numbers[tag] {
        None => Some(None),
        Some(n) => u32::try_from(n).ok().map(Some),
    };
    Some(Header {
        info: ImageInfo {
            vid: numbers[0]?.try_into().ok()?,
            pid: numbers[1]?.try_into().ok()?,
            version: numbers[2]?.try_into().ok()?,
            version_string,
            min_applicable: optional(5)?,
            max_applicable: optional(6)?,
            release_notes_url: text(7),
        },
        payload_size: numbers[4]?,
        digest_type: numbers[8]?,
        digest: strings.get(&9)?.to_vec(),
    })
}

/// Builds an image file. Not `cfg(test)`: the tests of other crates use it.
pub mod fake {
    use super::*;

    pub fn image(vid: u16, pid: u16, version: u32, payload: &[u8]) -> Vec<u8> {
        let mut tlv = vec![0x15];
        let mut number = |tag: u8, n: u32| {
            tlv.extend([0x26, tag]);
            tlv.extend(n.to_le_bytes());
        };
        number(0, vid.into());
        number(1, pid.into());
        number(2, version);
        let text = format!("{version}.0");
        number(4, payload.len() as u32);
        number(8, 1);
        tlv.extend([0x2c, 3, text.len() as u8]);
        tlv.extend(text.as_bytes());
        tlv.extend([0x30, 9, 32]);
        tlv.extend(Sha256::digest(payload));
        tlv.push(0x18);

        let mut file = FILE_IDENTIFIER.to_le_bytes().to_vec();
        file.extend(((PREFIX_LEN + tlv.len() + payload.len()) as u64).to_le_bytes());
        file.extend((tlv.len() as u32).to_le_bytes());
        file.extend(tlv);
        file.extend(payload);
        file
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn verify_bytes(bytes: &[u8]) -> Result<ImageInfo, String> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("image");
        std::fs::write(&path, bytes).unwrap();
        verify(&path)
    }

    /// Written by `ota_image_tool.py` of connectedhomeip: `create -v 0xFFF1
    /// -p 0x8000 -vn 0x10203 -vs "1.2.3-rc1" -da sha256 -mi 1 -ma 0x10202
    /// -rn "https://example.com/notes"`. Taken from the tests of rs-matter's
    /// `ota.rs` (Apache-2.0, Project CHIP Authors), as is the payload.
    const CHIP_HEADER: &str = "1ef1ee1b9b000000000000006a000000152500f1ff25010080260203020100\
        2c0309312e322e332d72633124042124050126060202010\
        02c071968747470733a2f2f6578616d706c652e636f6d2f6e6f7465732408013009\
        20c1219a040ea3653153b621cada6358dfb49a8cbdb807e4d762d2262c6ee8079118";

    #[test]
    fn reads_an_image_made_by_the_official_tool() {
        let hex: String = CHIP_HEADER.split_whitespace().collect();
        let mut image: Vec<u8> = (0..hex.len()).step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap()).collect();
        image.extend(b"rs-matter OTA image test payload\n");
        let info = verify_bytes(&image).unwrap();
        assert_eq!(info, ImageInfo {
            vid: 0xFFF1, pid: 0x8000, version: 0x10203, version_string: "1.2.3-rc1".into(),
            min_applicable: Some(1), max_applicable: Some(0x10202),
            release_notes_url: Some("https://example.com/notes".into()),
        });
        assert!(info.is_update_for(1) && info.is_update_for(0x10202));
        assert!(!info.is_update_for(0) && !info.is_update_for(0x10203));
    }

    #[test]
    fn a_damaged_image_is_refused() {
        let good = fake::image(0xFFF1, 0x8000, 2, b"payload");
        assert_eq!(verify_bytes(&good).unwrap().version_string, "2.0");

        let mut flipped = good.clone();
        *flipped.last_mut().unwrap() ^= 1;
        assert!(verify_bytes(&flipped).unwrap_err().contains("damaged"));
        assert!(verify_bytes(&good[..good.len() - 1]).unwrap_err().contains("as long as"));
        assert!(verify_bytes(&[&good[..], b"x"].concat()).unwrap_err().contains("as long as"));
        assert!(verify_bytes(b"<html>not found</html>").unwrap_err().contains("not a Matter"));
        assert!(verify_bytes(b"").is_err());
    }

    #[test]
    fn no_header_makes_the_parser_panic() {
        let good = fake::image(0xFFF1, 0x8000, 2, b"payload");
        for i in 0..good.len() {
            let _ = verify_bytes(&good[..i]);
            for value in [0, 0x18, 0x2f, 0x7f, 0xff] {
                let mut bad = good.clone();
                bad[i] = value;
                let _ = verify_bytes(&bad);
            }
        }
    }
}
