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

const OK: [u8; 7] = [0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00];
const EOF: [u8; 5] = [0xfe, 0x00, 0x00, 0x02, 0x00];

/// Greet one client and accept whatever it logs in with.
fn try_greet(s: &mut TcpStream) -> io::Result<()> {
    try_write_packet(s, 0, &handshake_greeting())?;
    try_read_packet(s)?;
    try_write_packet(s, 2, &OK)
}

/// Answer a query with one row of text cells; `None` is NULL.
fn try_write_row(s: &mut TcpStream, cells: &[Option<&str>]) -> io::Result<()> {
    let count = u8::try_from(cells.len()).map_err(io::Error::other)?;
    let mut row = Vec::new();
    try_write_packet(s, 1, &[count])?;
    for (seq, cell) in (2..).zip(cells) {
        match cell {
            Some(text) => lenc_bytes(&mut row, text.as_bytes()),
            None => row.push(0xfb),
        }
        try_write_packet(s, seq, &column_definition("c", 33, 255, 0xfd, 0, 0))?;
    }
    try_write_packet(s, count + 2, &EOF)?;
    try_write_packet(s, count + 3, &row)?;
    try_write_packet(s, count + 4, &EOF)
}

/// Serve one connection: every query holding `asked` answers the one cell `answer`, every other command is OK.
fn serve_cell(mut s: TcpStream, asked: &str, answer: Option<&str>) -> io::Result<()> {
    try_greet(&mut s)?;
    while let Ok(command) = try_read_packet(&mut s) {
        if command.first() == Some(&0x01) {
            break;
        }
        if command.first() == Some(&0x03)
            && command.windows(asked.len()).any(|w| w == asked.as_bytes())
        {
            try_write_row(&mut s, &[answer])?;
        } else {
            try_write_packet(&mut s, 1, &OK)?;
        }
    }
    Ok(())
}

/// The URL of a loopback server that answers every count query with `answer`, ended with the calling thread.
pub fn answering_counts(answer: &'static str) -> String {
    answering("COUNT(", Some(answer))
}

/// The URL of a loopback server that answers every query holding `asked` with the one cell `answer`.
pub(crate) fn answering(asked: &'static str, answer: Option<&'static str>) -> String {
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
                if let Err(e) = serve_cell(client, asked, answer) {
                    eprintln!("fake MySQL server: {e:?}");
                }
            });
        }
    });
    format!("mysql://root@127.0.0.1:{port}/db")
}

/// The answer of a scripted server to a statement: one row of cells, or an error code.
#[cfg(test)]
pub(crate) type Reply = Result<&'static [&'static str], u16>;

/// The error a server closes an idle connection with; a scripted server hangs up after it.
#[cfg(test)]
pub(crate) const HANGS_UP: u16 = 4031;

/// The URL of a server that answers a query by the first entry of `script` it holds, an error as a missing privilege reads, and any other command OK.
#[cfg(test)]
pub(crate) fn scripted(script: &'static [(&'static str, Reply)]) -> String {
    let listener = crate::test_stub::bind();
    let port = listener.local_addr().expect("a loopback port").port();
    std::thread::spawn(move || {
        for mut s in listener.incoming().flatten() {
            try_greet(&mut s).expect("greet");
            while let Ok(command) = try_read_packet(&mut s) {
                let asks = |what: &str| command.windows(what.len()).any(|w| w == what.as_bytes());
                if command.first() == Some(&0x01) {
                    break;
                }
                match script.iter().find(|(asked, _)| asks(asked)) {
                    Some((_, Ok(cells))) => {
                        let row: Vec<Option<&str>> = cells.iter().copied().map(Some).collect();
                        try_write_row(&mut s, &row).expect("the row");
                    }
                    Some((asked, Err(code))) => {
                        let said = format!("#42000{asked} needs the REPLICATION CLIENT privilege");
                        let refusal = [&[0xff], &code.to_le_bytes()[..], said.as_bytes()].concat();
                        write_packet(&mut s, 1, &refusal);
                        if *code == HANGS_UP {
                            break;
                        }
                    }
                    None if command.first() == Some(&0x16) => write_prepared(&mut s, &command),
                    None if command.first() == Some(&0x19) => {}
                    None => write_packet(&mut s, 1, &OK),
                }
            }
        }
    });
    format!("mysql://root@127.0.0.1:{port}/db")
}

/// Answer a statement to prepare as one of its `?` parameters and no columns, so that running it gives no row.
#[cfg(test)]
fn write_prepared(s: &mut TcpStream, command: &[u8]) {
    let params = command.split(|b| *b == b'?').skip(1).count();
    let params = u8::try_from(params).expect("fewer than 256 parameters");
    write_packet(s, 1, &[0, 1, 0, 0, 0, 0, 0, params, 0, 0, 0, 0]);
    for seq in 0..params {
        let param = column_definition("?", 33, 255, 0xfd, 0, 0);
        write_packet(s, seq + 2, &param);
    }
    if params > 0 {
        write_packet(s, params + 2, &EOF);
    }
}

/// The URL of a server that closes a connection on its first ping and answers any other command OK, and the count of the connections it greeted.
#[cfg(test)]
pub(crate) fn deaf_to_pings() -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    let listener = crate::test_stub::bind();
    let port = listener.local_addr().expect("a loopback port").port();
    let greeted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = greeted.clone();
    std::thread::spawn(move || {
        for mut s in listener.incoming().flatten() {
            try_greet(&mut s).expect("greet");
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            while let Ok(command) = try_read_packet(&mut s) {
                if matches!(command.first(), Some(&0x01 | &0x0e)) {
                    break;
                }
                write_packet(&mut s, 1, &OK);
            }
        }
    });
    (format!("mysql://root@127.0.0.1:{port}/db"), greeted)
}

/// The URL of a server that prepares any statement as one of `params` parameters and answers its execution with the one text cell `answer`.
#[cfg(test)]
pub(crate) fn preparing(params: u8, answer: &'static str) -> String {
    let listener = crate::test_stub::bind();
    let port = listener.local_addr().expect("a loopback port").port();
    let column = || column_definition("c", 33, 255, 0xfd, 0, 0);
    std::thread::spawn(move || {
        for mut s in listener.incoming().flatten() {
            try_greet(&mut s).expect("greet");
            while let Ok(command) = try_read_packet(&mut s) {
                let mut row = vec![0x00, 0x00];
                lenc_bytes(&mut row, answer.as_bytes());
                let packets = match command.first() {
                    Some(0x01) => break,
                    Some(0x16) => {
                        let mut all = vec![vec![0, 1, 0, 0, 0, 1, 0, params, 0, 0, 0, 0]];
                        all.extend((0..params).map(|_| column()));
                        all.extend([EOF.to_vec(), column(), EOF.to_vec()]);
                        all
                    }
                    Some(0x17) => vec![vec![1], column(), EOF.to_vec(), row, EOF.to_vec()],
                    Some(0x19) => continue,
                    _ => vec![OK.to_vec()],
                };
                for (seq, packet) in (1..).zip(&packets) {
                    write_packet(&mut s, seq, packet);
                }
            }
        }
    });
    format!("mysql://root@127.0.0.1:{port}/db")
}

/// One binlog event without a position of its own, as a dump sends it: the OK byte, the header, the body.
#[cfg(test)]
fn dumped(t: mysql_common::binlog::consts::EventType, at: u32, body: &[u8]) -> Vec<u8> {
    let size = u32::try_from(19 + body.len()).unwrap_or(u32::MAX);
    let mut p = vec![0x00];
    p.extend(at.to_le_bytes());
    p.push(event_type_byte(t));
    p.extend(1u32.to_le_bytes());
    p.extend(size.to_le_bytes());
    p.extend([0; 6]);
    p.extend(body);
    p
}

/// The URL of a server whose log ends at `end` and whose dump walks `files`, each with its start time and no transaction, then ends.
#[cfg(test)]
pub(crate) fn dumping_quiet_files(
    end: (&'static str, &'static str),
    files: &'static [(&'static str, u32)],
) -> String {
    use mysql_common::binlog::consts::EventType;
    let listener = crate::test_stub::bind();
    let port = listener.local_addr().expect("a loopback port").port();
    std::thread::spawn(move || {
        let (mut s, _) = listener.accept().expect("the stream connects");
        try_greet(&mut s).expect("greet");
        while let Ok(command) = try_read_packet(&mut s) {
            let asks = |what: &[u8]| command.windows(what.len()).any(|w| w == what);
            if command.first() == Some(&0x12) {
                break;
            } else if asks(b"SHOW BINARY LOG STATUS") || asks(b"SHOW MASTER STATUS") {
                try_write_row(&mut s, &[Some(end.0), Some(end.1)]).expect("the end of the log");
            } else if asks(b"lower_case_table_names") {
                try_write_row(&mut s, &[Some("0")]).expect("the case rule");
            } else {
                write_packet(&mut s, 1, &OK);
            }
        }
        let mut version = b"8.0.99".to_vec();
        version.resize(50, 0);
        let mut seq = 1;
        for (file, started) in files {
            let rotate = [&4u64.to_le_bytes()[..], file.as_bytes()].concat();
            let format = [&[4, 0], &version[..], &[0; 4], &[19], &[0; 41], &[0; 5]].concat();
            for event in [
                dumped(EventType::ROTATE_EVENT, 0, &rotate),
                dumped(EventType::FORMAT_DESCRIPTION_EVENT, *started, &format),
            ] {
                write_packet(&mut s, seq, &event);
                seq += 1;
            }
        }
        write_packet(&mut s, seq, &EOF);
    });
    format!("mysql://root@127.0.0.1:{port}/db")
}
