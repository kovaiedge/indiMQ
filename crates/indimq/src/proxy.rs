//! PROXY protocol v1 (text) and v2 (binary), as sent by HAProxy, AWS NLB,
//! nginx and Traefik in front of the broker. Reads exactly the header and
//! nothing after it, so TLS / WebSocket / MQTT bytes are left untouched.

use std::{
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
};

use tokio::io::{AsyncRead, AsyncReadExt};

const V2_SIG: [u8; 12] = [0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51, 0x55, 0x49, 0x54, 0x0A];
/// Longest v1 header (spec: 107 bytes including CRLF).
const V1_MAX: usize = 107;
/// Cap on v2 address + TLV block.
const V2_MAX: usize = 4096;

fn bad(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("PROXY protocol: {msg}"))
}

/// Read a PROXY header. `Ok(Some(addr))` = the original client address,
/// `Ok(None)` = a health check / LOCAL connection (use the socket's peer).
pub(crate) async fn read_header<R: AsyncRead + Unpin>(r: &mut R) -> io::Result<Option<SocketAddr>> {
    let mut head = [0u8; 5];
    r.read_exact(&mut head).await?;
    if &head == b"PROXY" {
        return read_v1(r).await;
    }
    if head == V2_SIG[..5] {
        return read_v2(r).await;
    }
    Err(bad("missing header"))
}

async fn read_v1<R: AsyncRead + Unpin>(r: &mut R) -> io::Result<Option<SocketAddr>> {
    let mut line = Vec::with_capacity(64);
    line.extend_from_slice(b"PROXY");
    loop {
        if line.len() >= V1_MAX {
            return Err(bad("v1 header too long"));
        }
        line.push(r.read_u8().await?);
        if line.ends_with(b"\r\n") {
            break;
        }
    }
    let text = std::str::from_utf8(&line[..line.len() - 2]).map_err(|_| bad("v1 header not ASCII"))?;
    parse_v1(text)
}

fn parse_v1(text: &str) -> io::Result<Option<SocketAddr>> {
    let mut it = text.split(' ');
    if it.next() != Some("PROXY") {
        return Err(bad("v1 header"));
    }
    match it.next() {
        Some("UNKNOWN") => Ok(None),
        Some(fam @ ("TCP4" | "TCP6")) => {
            let src: IpAddr = it.next().and_then(|s| s.parse().ok()).ok_or_else(|| bad("v1 source address"))?;
            let _dst: IpAddr = it.next().and_then(|s| s.parse().ok()).ok_or_else(|| bad("v1 destination address"))?;
            let sport: u16 = it.next().and_then(|s| s.parse().ok()).ok_or_else(|| bad("v1 source port"))?;
            let _dport: u16 = it.next().and_then(|s| s.parse().ok()).ok_or_else(|| bad("v1 destination port"))?;
            if (fam == "TCP4") != src.is_ipv4() || it.next().is_some() {
                return Err(bad("v1 header"));
            }
            Ok(Some(SocketAddr::new(src, sport)))
        }
        _ => Err(bad("v1 protocol")),
    }
}

async fn read_v2<R: AsyncRead + Unpin>(r: &mut R) -> io::Result<Option<SocketAddr>> {
    let mut rest = [0u8; 11];
    r.read_exact(&mut rest).await?;
    if rest[..7] != V2_SIG[5..] {
        return Err(bad("v2 signature"));
    }
    let ver_cmd = rest[7];
    let fam = rest[8];
    let len = u16::from_be_bytes([rest[9], rest[10]]) as usize;
    if ver_cmd >> 4 != 2 {
        return Err(bad("v2 version"));
    }
    if len > V2_MAX {
        return Err(bad("v2 header too long"));
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body).await?;
    match ver_cmd & 0x0F {
        0 => Ok(None), // LOCAL: health check from the proxy itself
        1 => parse_v2_addr(fam, &body),
        _ => Err(bad("v2 command")),
    }
}

fn parse_v2_addr(fam: u8, b: &[u8]) -> io::Result<Option<SocketAddr>> {
    match fam >> 4 {
        // AF_INET: src(4) dst(4) sport(2) dport(2)
        1 if b.len() >= 12 => {
            let ip = Ipv4Addr::new(b[0], b[1], b[2], b[3]);
            Ok(Some(SocketAddr::new(ip.into(), u16::from_be_bytes([b[8], b[9]]))))
        }
        // AF_INET6: src(16) dst(16) sport(2) dport(2)
        2 if b.len() >= 36 => {
            let mut a = [0u8; 16];
            a.copy_from_slice(&b[..16]);
            Ok(Some(SocketAddr::new(Ipv6Addr::from(a).into(), u16::from_be_bytes([b[32], b[33]]))))
        }
        // AF_UNSPEC / AF_UNIX: no usable address
        0 | 3 => Ok(None),
        _ => Err(bad("v2 address block")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn parse(bytes: &[u8]) -> (io::Result<Option<SocketAddr>>, Vec<u8>) {
        let mut r = bytes;
        let res = read_header(&mut r).await;
        (res, r.to_vec())
    }

    #[tokio::test]
    async fn v1_tcp4_and_leftover_untouched() {
        let (a, rest) = parse(b"PROXY TCP4 192.0.2.7 198.51.100.1 51000 1883\r\n\x10\x0c").await;
        assert_eq!(a.unwrap(), Some("192.0.2.7:51000".parse().unwrap()));
        assert_eq!(rest, b"\x10\x0c", "MQTT bytes after the header must not be consumed");
    }

    #[tokio::test]
    async fn v1_tcp6_unknown_and_garbage() {
        let (a, _) = parse(b"PROXY TCP6 2001:db8::1 2001:db8::2 4000 1883\r\n").await;
        assert_eq!(a.unwrap(), Some("[2001:db8::1]:4000".parse().unwrap()));
        assert_eq!(parse(b"PROXY UNKNOWN\r\n").await.0.unwrap(), None);
        assert!(parse(b"PROXY TCP4 1.2.3.4 5.6.7.8 x 1\r\n").await.0.is_err());
        assert!(parse(b"PROXY TCP4 2001:db8::1 5.6.7.8 1 1\r\n").await.0.is_err());
        assert!(parse(b"\x10\x0c\x00\x04MQTT").await.0.is_err());
        assert!(parse(&[b"PROXY ".as_slice(), &[b'A'; 200]].concat()).await.0.is_err());
    }

    #[tokio::test]
    async fn v2_inet_inet6_local() {
        let mut h = V2_SIG.to_vec();
        h.extend_from_slice(&[0x21, 0x11, 0, 12, 10, 0, 0, 9, 10, 0, 0, 1, 0x1F, 0x90, 0x07, 0x5B]);
        h.extend_from_slice(b"\x10");
        let (a, rest) = parse(&h).await;
        assert_eq!(a.unwrap(), Some("10.0.0.9:8080".parse().unwrap()));
        assert_eq!(rest, b"\x10");

        let mut h6 = V2_SIG.to_vec();
        h6.extend_from_slice(&[0x21, 0x21, 0, 36]);
        let mut src = [0u8; 16];
        src[15] = 1;
        h6.extend_from_slice(&src);
        h6.extend_from_slice(&[0u8; 16]);
        h6.extend_from_slice(&[0x00, 0x50, 0x07, 0x5B]);
        assert_eq!(parse(&h6).await.0.unwrap(), Some("[::1]:80".parse().unwrap()));

        let mut local = V2_SIG.to_vec();
        local.extend_from_slice(&[0x20, 0x00, 0, 0]);
        assert_eq!(parse(&local).await.0.unwrap(), None);

        let mut huge = V2_SIG.to_vec();
        huge.extend_from_slice(&[0x21, 0x11, 0xFF, 0xFF]);
        assert!(parse(&huge).await.0.is_err());
    }
}
