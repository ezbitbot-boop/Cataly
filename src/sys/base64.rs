//! Standard base64 with padding (RFC 4648 section 4): the one encoder and the one strict decoder,
//! used for OMP's chunks, Discord profile images, worker file transfers, SSH key fingerprints and,
//! compiled into `cataly-voice` too, realtime audio.

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard base64 with padding.
pub(crate) fn encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk.first().copied().unwrap_or(0),
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for (i, shift) in [18u32, 12, 6, 0].into_iter().enumerate() {
            if i <= chunk.len() {
                let index = usize::try_from((n >> shift) & 63).unwrap_or(0);
                out.push(char::from(ALPHABET.get(index).copied().unwrap_or(b'A')));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Strict standard base64: padding is final and the unused bits must be zero.
pub(crate) fn decode(text: &str) -> Option<Vec<u8>> {
    fn value(c: u8) -> Option<u8> {
        match c {
            b'A'..=b'Z' => Some(c - b'A'),
            b'a'..=b'z' => Some(c - b'a' + 26),
            b'0'..=b'9' => Some(c - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let (quads, rest) = text.as_bytes().as_chunks::<4>();
    if !rest.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(quads.len() * 3);
    for (i, &[a, b, c, d]) in quads.iter().enumerate() {
        let (a, b) = (value(a)?, value(b)?);
        out.push(a << 2 | b >> 4);
        if c == b'=' {
            return (i + 1 == quads.len() && d == b'=' && b.trailing_zeros() >= 4).then_some(out);
        }
        let c = value(c)?;
        out.push(b << 4 | c >> 2);
        if d == b'=' {
            return (i + 1 == quads.len() && c.trailing_zeros() >= 2).then_some(out);
        }
        out.push(c << 6 | value(d)?);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_matches_the_standard() {
        assert_eq!(encode(b""), "");
        assert_eq!(encode(b"f"), "Zg==");
        assert_eq!(encode(b"fo"), "Zm8=");
        assert_eq!(encode(b"foo"), "Zm9v");
        assert_eq!(encode(b"foobar"), "Zm9vYmFy");
    }

    #[test]
    fn decode_is_strict() {
        for sample in [&b""[..], b"f", b"fo", b"foo", b"foob", "한글".as_bytes()] {
            assert_eq!(decode(&encode(sample)).unwrap(), sample);
        }
        assert_eq!(decode("Zm9v").unwrap(), b"foo");
        for bad in ["Zm9", "Zm=v", "Zm9v=", "Zh==", "Zm9-", "Zg==Zg=="] {
            assert!(decode(bad).is_none(), "{bad}");
        }
    }
}
