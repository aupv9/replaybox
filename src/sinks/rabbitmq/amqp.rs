//! A blocking AMQP 0-9-1 connection that only publishes, one message at a time.
//!
//! Client libraries bring an async runtime and buffer publishes, so one that timed out
//! can still leave later and overtake the events after it. Here nothing is left behind
//! once the connection is dropped.

use std::{
    io::{self, Read, Write},
    net::{SocketAddr, TcpStream, ToSocketAddrs},
    sync::{Arc, mpsc},
    thread,
    time::{Duration, Instant},
};

use rustls::{ClientConfig, ClientConnection, StreamOwned, pki_types::ServerName};
use socket2::SockRef;

const FRAME_MAX: u32 = 131_072;
/// Every broker has to take frames of this size.
const FRAME_MIN: u32 = 4096;
/// Both sides may drop a connection that is silent for twice as long. The broker sends
/// something at least this often, here connections are never idle for that long.
const HEARTBEAT_SECONDS: u16 = 60;
const MAX_SILENCE: Duration = Duration::from_secs(2 * HEARTBEAT_SECONDS as u64);

const METHOD: u8 = 1;
const HEADER: u8 = 2;
const BODY: u8 = 3;
const HEARTBEAT: u8 = 8;
const FRAME_END: u8 = 0xCE;

/// Class and method number.
pub(super) type Method = (u16, u16);
const START: Method = (10, 10);
const START_OK: Method = (10, 11);
const TUNE: Method = (10, 30);
const TUNE_OK: Method = (10, 31);
const OPEN: Method = (10, 40);
const OPEN_OK: Method = (10, 41);
const CLOSE: Method = (10, 50);
const CLOSE_OK: Method = (10, 51);
const BLOCKED: Method = (10, 60);
const UNBLOCKED: Method = (10, 61);
const CHANNEL_OPEN: Method = (20, 10);
const CHANNEL_OPEN_OK: Method = (20, 11);
const CHANNEL_CLOSE: Method = (20, 40);
const PUBLISH: Method = (60, 40);
const RETURN: Method = (60, 50);
const ACK: Method = (60, 80);
const NACK: Method = (60, 120);
const CONFIRM_SELECT: Method = (85, 10);
const CONFIRM_SELECT_OK: Method = (85, 11);

pub struct Server {
    pub host: String,
    pub port: u16,
    pub tls: Option<(Arc<ClientConfig>, ServerName<'static>)>,
    pub user: String,
    pub password: String,
    pub vhost: String,
}

pub struct Message<'a> {
    pub exchange: &'a str,
    pub routing_key: &'a str,
    pub id: &'a str,
    pub headers: Vec<(&'a str, Value<'a>)>,
    pub body: &'a str,
}

pub enum Value<'a> {
    Text(&'a str),
    Integer(i64),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Answer {
    Confirmed,
    Refused,
    /// No queue took it, with the reply code of the broker.
    Returned(u16),
    /// The broker is short of memory or disk. It has stopped reading, but may still
    /// take the message when it goes on. Keep the connection until then.
    Blocked,
}

/// After any of these the connection must be dropped.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// Never connected, lost or timed out. Says nothing about a message on its way.
    Lost(String),
    /// Closed by the broker with this code and its name, such as 404 NOT_FOUND. The rest
    /// of its text may quote the message or the user, so it is left out.
    Closed(u16, String),
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Lost(match error.kind() {
            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => "timed out".to_owned(),
            io::ErrorKind::UnexpectedEof => "connection lost".to_owned(),
            _ => error.to_string(),
        })
    }
}

type Result<T> = std::result::Result<T, Error>;

/// Bounds every read and write by the same deadline, also when bytes only trickle in.
struct Socket {
    stream: TcpStream,
    /// None makes reads return at once.
    deadline: Option<Instant>,
}

impl Socket {
    fn remaining(&self) -> io::Result<Option<Duration>> {
        let Some(deadline) = self.deadline else {
            return Ok(None);
        };
        match deadline.saturating_duration_since(Instant::now()) {
            Duration::ZERO => Err(io::ErrorKind::TimedOut.into()),
            left => Ok(Some(left)),
        }
    }
}

impl Read for Socket {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if let Some(left) = self.remaining()? {
            self.stream.set_read_timeout(Some(left))?;
        }
        self.stream.read(buffer)
    }
}

impl Write for Socket {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if let Some(left) = self.remaining()? {
            self.stream.set_write_timeout(Some(left))?;
        }
        self.stream.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

enum Stream {
    Plain(Socket),
    Tls(Box<StreamOwned<ClientConnection, Socket>>),
}

impl Stream {
    fn socket(&mut self) -> &mut Socket {
        match self {
            Self::Plain(socket) => socket,
            Self::Tls(stream) => &mut stream.sock,
        }
    }

    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Plain(socket) => socket.read(buffer),
            Self::Tls(stream) => stream.read(buffer),
        }
    }

    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        match self {
            Self::Plain(socket) => socket.write_all(bytes),
            Self::Tls(stream) => {
                stream.write_all(bytes)?;
                stream.flush()
            }
        }
    }
}

pub struct Connection {
    stream: Stream,
    received: Vec<u8>,
    frame_max: u32,
    published: u64,
    /// The last publish has not been confirmed or refused yet.
    unsettled: bool,
    blocked: bool,
    heard: Instant,
}

impl Connection {
    /// Connect, log in and prepare a channel with publisher confirms.
    pub fn open(server: &Server, deadline: Instant) -> Result<Self> {
        let stream = connect(server, deadline)?;
        stream.set_nodelay(true)?;
        // Dropping the connection then discards what has not been sent yet. Otherwise
        // the system would go on sending a publish that has long been given up.
        SockRef::from(&stream).set_linger(Some(Duration::ZERO))?;
        let socket = Socket {
            stream,
            deadline: Some(deadline),
        };
        let stream = match &server.tls {
            None => Stream::Plain(socket),
            Some((config, name)) => {
                let tls = ClientConnection::new(config.clone(), name.clone())
                    .map_err(|error| Error::Lost(error.to_string()))?;
                Stream::Tls(Box::new(StreamOwned::new(tls, socket)))
            }
        };
        let mut connection = Self {
            stream,
            received: Vec::new(),
            frame_max: FRAME_MAX,
            published: 0,
            unsettled: false,
            blocked: false,
            heard: Instant::now(),
        };
        connection.handshake(server)?;
        Ok(connection)
    }

    fn handshake(&mut self, server: &Server) -> Result<()> {
        self.stream.write(b"AMQP\x00\x00\x09\x01")?;
        self.expect(START)?;

        let mut capabilities = Vec::new();
        for name in [
            "authentication_failure_close",
            "basic.nack",
            "connection.blocked",
            "publisher_confirms",
        ] {
            put_short(&mut capabilities, name);
            capabilities.extend([b't', 1]);
        }
        let mut properties = Vec::new();
        put_field(&mut properties, "product", &Value::Text("relaybox"));
        put_short(&mut properties, "capabilities");
        properties.push(b'F');
        put_long(&mut properties, &capabilities);
        let mut arguments = Vec::new();
        put_long(&mut arguments, &properties);
        put_short(&mut arguments, "PLAIN");
        let response = format!("\0{}\0{}", server.user, server.password);
        put_long(&mut arguments, response.as_bytes());
        put_short(&mut arguments, "en_US");
        self.send(0, START_OK, &arguments)?;

        let tune = self.expect(TUNE)?;
        let mut fields = Fields(&tune);
        let (channel_max, frame_max) = (fields.short()?, fields.long()?);
        if frame_max != 0 {
            self.frame_max = frame_max.clamp(FRAME_MIN, FRAME_MAX);
        }
        let mut arguments = channel_max.to_be_bytes().to_vec();
        arguments.extend(self.frame_max.to_be_bytes());
        arguments.extend(HEARTBEAT_SECONDS.to_be_bytes());
        self.send(0, TUNE_OK, &arguments)?;

        let mut arguments = Vec::new();
        put_short(&mut arguments, &server.vhost);
        arguments.extend([0, 0]);
        self.send(0, OPEN, &arguments)?;
        self.expect(OPEN_OK)?;
        self.send(1, CHANNEL_OPEN, &[0])?;
        self.expect(CHANNEL_OPEN_OK)?;
        self.send(1, CONFIRM_SELECT, &[0])?;
        self.expect(CONFIRM_SELECT_OK)?;
        Ok(())
    }

    /// Take in what the broker sent while the connection was idle, without waiting.
    pub fn poll(&mut self) -> Result<()> {
        self.stream.socket().deadline = None;
        self.stream.socket().stream.set_nonblocking(true)?;
        let result = loop {
            match self.receive() {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break Ok(()),
                Err(error) => break Err(error.into()),
            }
        };
        self.stream.socket().stream.set_nonblocking(false)?;
        while let Some(frame) = self.next_frame()? {
            if let Some((ACK | NACK, _)) = self.handle(frame)? {
                self.unsettled = false;
            }
        }
        if self.heard.elapsed() > MAX_SILENCE {
            return Err(Error::Lost("connection lost".to_owned()));
        }
        result
    }

    /// Whether another message can be published now.
    pub fn is_ready(&self) -> bool {
        !self.blocked && !self.unsettled
    }

    /// Publish a persistent message and wait until the broker has taken it over.
    pub fn publish(&mut self, message: &Message, deadline: Instant) -> Result<Answer> {
        self.stream.socket().deadline = Some(deadline);

        let mut arguments = vec![0, 0];
        put_short(&mut arguments, message.exchange);
        put_short(&mut arguments, message.routing_key);
        arguments.push(1); // mandatory
        let mut bytes = method_frame(1, PUBLISH, &arguments);

        let mut headers = Vec::new();
        for (name, value) in &message.headers {
            put_field(&mut headers, name, value);
        }
        let mut header = vec![0, 60, 0, 0];
        header.extend((message.body.len() as u64).to_be_bytes());
        // Content type, headers, delivery mode and message id.
        header.extend((1_u16 << 15 | 1 << 13 | 1 << 12 | 1 << 7).to_be_bytes());
        put_short(&mut header, "application/json");
        put_long(&mut header, &headers);
        header.push(2); // persistent
        put_short(&mut header, message.id);
        put_frame(&mut bytes, HEADER, 1, &header);
        for part in message.body.as_bytes().chunks(self.frame_max as usize - 8) {
            put_frame(&mut bytes, BODY, 1, part);
        }
        self.stream.write(&bytes)?;
        self.published += 1;
        self.unsettled = true;

        let mut returned = None;
        loop {
            let Some((method, arguments)) = self.next_method()? else {
                return Ok(Answer::Blocked);
            };
            let mut fields = Fields(&arguments);
            match method {
                // Comes before the confirm.
                RETURN => returned = Some(fields.short()?),
                ACK | NACK if fields.longlong()? == self.published => {
                    self.unsettled = false;
                    return Ok(match returned {
                        _ if method == NACK => Answer::Refused,
                        Some(code) => Answer::Returned(code),
                        None => Answer::Confirmed,
                    });
                }
                _ => return Err(unexpected()),
            }
        }
    }

    /// Say goodbye, so that the broker does not log a lost connection.
    pub fn close(mut self, deadline: Instant) {
        self.stream.socket().deadline = Some(deadline);
        // Code 200, no text, not caused by a method.
        if self.send(0, CLOSE, &[0, 200, 0, 0, 0, 0, 0]).is_ok() {
            let _ = self.expect(CLOSE_OK);
        }
    }

    fn send(&mut self, channel: u16, method: Method, arguments: &[u8]) -> Result<()> {
        Ok(self
            .stream
            .write(&method_frame(channel, method, arguments))?)
    }

    fn expect(&mut self, wanted: Method) -> Result<Vec<u8>> {
        match self.next_method()? {
            Some((method, arguments)) if method == wanted => Ok(arguments),
            _ => Err(unexpected()),
        }
    }

    /// Wait for a method, or return None when the broker blocks the connection.
    fn next_method(&mut self) -> Result<Option<(Method, Vec<u8>)>> {
        loop {
            while let Some(frame) = self.next_frame()? {
                let method = self.handle(frame)?;
                if method.is_some() || self.blocked {
                    return Ok(method);
                }
            }
            self.receive()?;
        }
    }

    /// Deal with frames that may come at any time. Return other methods.
    fn handle(&mut self, (kind, payload): (u8, Vec<u8>)) -> Result<Option<(Method, Vec<u8>)>> {
        // The content of a returned message is of no interest.
        if kind != METHOD {
            return Ok(None);
        }
        let mut fields = Fields(&payload);
        let method = (fields.short()?, fields.short()?);
        match method {
            BLOCKED | UNBLOCKED => {
                self.blocked = method == BLOCKED;
                Ok(None)
            }
            CLOSE | CHANNEL_CLOSE => {
                let code = fields.short()?;
                let text = String::from_utf8_lossy(fields.short_string()?).into_owned();
                let name = text
                    .chars()
                    .take_while(|c| c.is_ascii_uppercase() || *c == '_');
                Err(Error::Closed(code, name.collect()))
            }
            _ => Ok(Some((method, payload[4..].to_vec()))),
        }
    }

    fn next_frame(&mut self) -> Result<Option<(u8, Vec<u8>)>> {
        let Some(head) = self.received.first_chunk::<7>() else {
            return Ok(None);
        };
        let kind = head[0];
        let size = u32::from_be_bytes([head[3], head[4], head[5], head[6]]);
        if !matches!(kind, METHOD | HEADER | BODY | HEARTBEAT) || size > self.frame_max {
            return Err(Error::Lost("the peer does not speak AMQP 0-9-1".to_owned()));
        }
        let end = 7 + size as usize;
        if self.received.len() <= end {
            return Ok(None);
        }
        if self.received[end] != FRAME_END {
            return Err(unexpected());
        }
        let payload = self.received[7..end].to_vec();
        self.received.drain(..=end);
        Ok(Some((kind, payload)))
    }

    fn receive(&mut self) -> io::Result<()> {
        let mut buffer = [0; 4096];
        match self.stream.read(&mut buffer)? {
            0 => Err(io::ErrorKind::UnexpectedEof.into()),
            count => {
                self.heard = Instant::now();
                self.received.extend_from_slice(&buffer[..count]);
                Ok(())
            }
        }
    }
}

fn unexpected() -> Error {
    Error::Lost("unexpected answer from the broker".to_owned())
}

/// Try the addresses of the host in turn, each for its share of the time left.
fn connect(server: &Server, deadline: Instant) -> Result<TcpStream> {
    let addresses = resolve(&server.host, server.port, deadline)?;
    let mut result = Err(Error::Lost("host has no address".to_owned()));
    for (index, address) in addresses.iter().enumerate() {
        let left = deadline.saturating_duration_since(Instant::now());
        let share = left / (addresses.len() - index) as u32;
        if share.is_zero() {
            break;
        }
        match TcpStream::connect_timeout(address, share) {
            Ok(stream) => return Ok(stream),
            Err(error) => result = Err(error.into()),
        }
    }
    result
}

/// The system's resolver has no timeout that could be set, so it gets its own thread.
fn resolve(host: &str, port: u16, deadline: Instant) -> Result<Vec<SocketAddr>> {
    let (sender, receiver) = mpsc::channel();
    let target = (host.to_owned(), port);
    thread::spawn(move || {
        let _ = sender.send(target.to_socket_addrs().map(Iterator::collect));
    });
    let left = deadline.saturating_duration_since(Instant::now());
    Ok(receiver
        .recv_timeout(left)
        .map_err(|_| Error::Lost("timed out looking up the host".to_owned()))??)
}

fn put_frame(bytes: &mut Vec<u8>, kind: u8, channel: u16, payload: &[u8]) {
    bytes.push(kind);
    bytes.extend(channel.to_be_bytes());
    put_long(bytes, payload);
    bytes.push(FRAME_END);
}

pub(super) fn method_frame(channel: u16, (class, method): Method, arguments: &[u8]) -> Vec<u8> {
    let mut payload = class.to_be_bytes().to_vec();
    payload.extend(method.to_be_bytes());
    payload.extend(arguments);
    let mut bytes = Vec::new();
    put_frame(&mut bytes, METHOD, channel, &payload);
    bytes
}

/// The caller makes sure that the text has at most 255 bytes.
fn put_short(bytes: &mut Vec<u8>, text: &str) {
    bytes.push(u8::try_from(text.len()).expect("short string"));
    bytes.extend(text.as_bytes());
}

fn put_long(bytes: &mut Vec<u8>, content: &[u8]) {
    bytes.extend((content.len() as u32).to_be_bytes());
    bytes.extend(content);
}

fn put_field(table: &mut Vec<u8>, name: &str, value: &Value) {
    put_short(table, name);
    match value {
        Value::Text(text) => {
            table.push(b'S');
            put_long(table, text.as_bytes());
        }
        Value::Integer(number) => {
            table.push(b'l');
            table.extend(number.to_be_bytes());
        }
    }
}

/// Reads the arguments of a method from the front.
struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk().ok_or_else(unexpected)?;
        self.0 = rest;
        Ok(*head)
    }

    fn short(&mut self) -> Result<u16> {
        self.take().map(u16::from_be_bytes)
    }

    fn long(&mut self) -> Result<u32> {
        self.take().map(u32::from_be_bytes)
    }

    fn longlong(&mut self) -> Result<u64> {
        self.take().map(u64::from_be_bytes)
    }

    fn short_string(&mut self) -> Result<&'a [u8]> {
        let [length] = self.take()?;
        let (text, rest) = self
            .0
            .split_at_checked(length.into())
            .ok_or_else(unexpected)?;
        self.0 = rest;
        Ok(text)
    }
}
