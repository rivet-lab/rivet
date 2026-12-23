//! A scripted in-process MySQL server: wire framing, and the offline stand for a source that answers counts.

use std::io::{self, Read, Write};
use std::net::TcpStream;

/// Frame a payload as a MySQL protocol packet: 3-byte LE length + seq id.
fn try_write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) -> io::Result<()> {
    let [b0, b1, b2, _] = u32::try_from(payload.len())
        .map_err(io::Error::other)?
        .to_le_bytes();
    stream.write_all(&[b0, b1, b2, seq])?;
    stream.write_all(payload)
}

/// [`try_write_packet`] for a test's own server, which fails the test on a socket error.
#[cfg(test)]
pub(crate) fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
    try_write_packet(stream, seq, payload)
        .unwrap_or_else(|e| panic!("fake MySQL server: write packet: {e:?}"));
}

/// The wire byte of a binlog event type, read back from the crate's own byte-to-type table.
#[cfg(test)]
pub(crate) fn event_type_byte(t: mysql_common::binlog::consts::EventType) -> u8 {
    (0..=u8::MAX)
        .find(|b| mysql_common::binlog::consts::EventType::try_from(*b) == Ok(t))
        .unwrap_or_else(|| panic!("every event type has a wire byte"))
}

/// Read one client packet (header + payload).
fn try_read_packet(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header)?;
    let len = usize::try_from(u32::from_le_bytes([header[0], header[1], header[2], 0]))
        .map_err(io::Error::other)?;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload)?;
    Ok(payload)
}

/// [`try_read_packet`] for a test's own server, which fails the test on a socket error.
#[cfg(test)]
pub(crate) fn read_packet(stream: &mut TcpStream) -> Vec<u8> {
    try_read_packet(stream).unwrap_or_else(|e| panic!("fake MySQL server: read packet: {e:?}"))
}

/// Length-encoded string (all our strings are < 251 bytes).
pub(crate) fn lenc_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    debug_assert!(bytes.len() < 251);
    out.push(u8::try_from(bytes.len()).unwrap_or(u8::MAX));
    out.extend_from_slice(bytes);
}

/// HandshakeV10 greeting advertising PROTOCOL_41 | SECURE_CONNECTION | PLUGIN_AUTH with `mysql_native_password`.
pub(crate) fn handshake_greeting() -> Vec<u8> {
    let mut p = Vec::new();
    p.push(0x0a);
    p.extend_from_slice(b"8.0.99\0");
    p.extend_from_slice(&1u32.to_le_bytes());
    p.extend_from_slice(b"abcdefgh");
    p.push(0x00);
    p.extend_from_slice(&0x8201u16.to_le_bytes());
    p.push(0x21);
    p.extend_from_slice(&0x0002u16.to_le_bytes());
    p.extend_from_slice(&0x0008u16.to_le_bytes());
    p.push(21);
    p.extend_from_slice(&[0u8; 10]);
    p.extend_from_slice(b"ijklmnopqrst\0");
    p.extend_from_slice(b"mysql_native_password\0");
    p
}

/// ColumnDefinition41 for a column of table `t`.
pub(crate) fn column_definition(
    name: &str,
    character_set: u16,
    column_length: u32,
    column_type: u8,
    flags: u16,
    decimals: u8,
) -> Vec<u8> {
    let mut p = Vec::new();
    lenc_bytes(&mut p, b"def");
    lenc_bytes(&mut p, b"");
    lenc_bytes(&mut p, b"t");
    lenc_bytes(&mut p, b"t");
    lenc_bytes(&mut p, name.as_bytes());
    lenc_bytes(&mut p, name.as_bytes());
    p.push(0x0c);
    p.extend_from_slice(&character_set.to_le_bytes());
    p.extend_from_slice(&column_length.to_le_bytes());
    p.push(column_type);
    p.extend_from_slice(&flags.to_le_bytes());
    p.push(decimals);
    p.extend_from_slice(&[0, 0]);
    p
}

/// Serve one connection: every query holding `COUNT(` answers the one cell `answer`, every other command is OK.
fn serve_counts(mut s: TcpStream, answer: &str) -> io::Result<()> {
    const OK: [u8; 7] = [0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00];
    const EOF: [u8; 5] = [0xfe, 0x00, 0x00, 0x02, 0x00];
    try_write_packet(&mut s, 0, &handshake_greeting())?;
    try_read_packet(&mut s)?;
    try_write_packet(&mut s, 2, &OK)?;
    while let Ok(command) = try_read_packet(&mut s) {
        if command.first() == Some(&0x01) {
            break;
        }
        if command.first() == Some(&0x03) && command.windows(6).any(|w| w == b"COUNT(") {
            let mut row = Vec::new();
            lenc_bytes(&mut row, answer.as_bytes());
            try_write_packet(&mut s, 1, &[0x01])?;
            try_write_packet(&mut s, 2, &column_definition("c", 33, 255, 0xfd, 0, 0))?;
            try_write_packet(&mut s, 3, &EOF)?;
            try_write_packet(&mut s, 4, &row)?;
            try_write_packet(&mut s, 5, &EOF)?;
        } else {
            try_write_packet(&mut s, 1, &OK)?;
        }
    }
    Ok(())
}

/// The URL of a loopback server that answers every count query with `answer`, ended with the calling thread.
pub fn answering_counts(answer: &'static str) -> String {
    let listener = crate::test_stub::bind();
    let port = listener.local_addr().map_or_else(
        |e| {
            eprintln!("fake MySQL server: no address: {e:?}");
            0
        },
        |addr| addr.port(),
    );
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            std::thread::spawn(move || {
                if let Err(e) = serve_counts(client, answer) {
                    eprintln!("fake MySQL server: {e:?}");
                }
            });
        }
    });
    format!("mysql://root@127.0.0.1:{port}/db")
}
