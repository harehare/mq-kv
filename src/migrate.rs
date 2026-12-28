//! `MIGRATE`: moving keys to another server.

use std::io::{self, BufRead, BufReader, Read as _};
use std::time::Duration;

use crate::address::Address;
use crate::db::Bytes;
use crate::replication::{Credentials, Stream, connect};
use crate::resp::{encode_command, number};

/// How long the other may be silent, unless told.
const TIMEOUT: Duration = Duration::from_secs(1);
/// A longer reply is no reply to what is sent here.
const MAX_REPLY: u64 = 64 * 1024;

/// What a `MIGRATE` asks for.
pub struct Request<'a> {
    host: &'a [u8],
    port: &'a [u8],
    /// Not checked, as it is for the other to say which it has.
    db: i64,
    timeout: Duration,
    /// Whether the keys stay here, too.
    pub copy: bool,
    replace: bool,
    user: Option<&'a [u8]>,
    password: Option<&'a [u8]>,
    /// Where the keys are among the arguments: from here on, this many.
    keys: (usize, usize),
}

impl<'a> Request<'a> {
    /// Reads `MIGRATE host port key|"" db timeout [COPY] [REPLACE]
    /// [AUTH password | AUTH2 user password] [KEYS key...]`.
    pub fn parse(args: &'a [Bytes]) -> Result<Self, &'static str> {
        const SYNTAX: &str = "ERR syntax error";
        const NUMBER: &str = "ERR value is not an integer or out of range";

        let [_, host, port, key, db, timeout, options @ ..] = args else {
            return Err(SYNTAX);
        };
        let (mut copy, mut replace, mut user, mut password) = (false, false, None, None);
        let mut keys = (3, 1);
        let mut words = options.iter();

        while let Some(word) = words.next() {
            match word.to_ascii_uppercase().as_slice() {
                b"COPY" => copy = true,
                b"REPLACE" => replace = true,
                b"AUTH" => {
                    user = None;
                    password = Some(words.next().ok_or(SYNTAX)?.as_slice());
                }
                b"AUTH2" => {
                    user = Some(words.next().ok_or(SYNTAX)?.as_slice());
                    password = Some(words.next().ok_or(SYNTAX)?.as_slice());
                }
                b"KEYS" if !key.is_empty() => {
                    return Err("ERR When using MIGRATE KEYS option, the key argument \
                                must be set to the empty string");
                }
                b"KEYS" => {
                    let count = words.len();
                    keys = (args.len() - count, count);
                    break;
                }
                _ => return Err(SYNTAX),
            }
        }

        let timeout = number(timeout).ok_or(NUMBER)?;
        let timeout = u64::try_from(timeout).ok().filter(|&ms| ms > 0);
        Ok(Self {
            host,
            port,
            db: number(db).ok_or(NUMBER)?,
            timeout: timeout.map_or(TIMEOUT, Duration::from_millis),
            copy,
            replace,
            user,
            password,
            keys,
        })
    }

    /// Where the keys are among `args`, from which argument on and how many.
    /// Also for what `parse` refuses, which is then not run.
    pub fn keys_in(args: &[Bytes]) -> (usize, usize) {
        Request::parse(args).map_or((3, 1), |request| request.keys)
    }
}

/// A key on its way.
pub struct Parcel {
    /// Its name.
    pub key: Bytes,
    /// What `DUMP` says of it.
    pub payload: Bytes,
    /// How long it has left, in ms.
    pub ttl: Option<u64>,
}

/// Why keys were not taken: the text of the error reply.
type Refusal = String;

fn failed(doing: &'static str) -> impl Fn(io::Error) -> Refusal {
    move |_| format!("IOERR error or timeout {doing}")
}

/// Reads a reply that is one line: whether it is an error, and which.
fn reply(from: &mut impl BufRead) -> io::Result<Result<(), String>> {
    let mut line = String::new();
    from.take(MAX_REPLY).read_line(&mut line)?;

    match (line.strip_suffix("\r\n"), line.chars().next()) {
        (Some(_), Some('+')) => Ok(Ok(())),
        (Some(line), Some('-')) => Ok(Err(format!(
            "ERR Target instance replied with error: {}",
            &line[1..]
        ))),
        _ => Err(io::Error::other("not a reply")),
    }
}

/// Sends `parcels`, telling which of them the other has now, and the first
/// error. This waits for the other: nothing here may change meanwhile, or a
/// change would be lost with the key.
pub fn send(
    request: &Request,
    known: &Credentials,
    parcels: &[Parcel],
    asking: bool,
) -> (Vec<Bytes>, Option<Refusal>) {
    let mut taken = Vec::new();
    let error = deliver(request, known, parcels, asking, &mut taken).err();
    (taken, error)
}

fn write(stream: &mut dyn Stream, out: &[u8]) -> io::Result<()> {
    stream.write_all(out)?;
    stream.flush()
}

fn deliver(
    request: &Request,
    known: &Credentials,
    parcels: &[Parcel],
    asking: bool,
    taken: &mut Vec<Bytes>,
) -> Result<(), Refusal> {
    const CONNECTING: &str = "connecting to the client";
    const WRITING: &str = "writing to target instance";
    const READING: &str = "reading from target instance";

    let host = str::from_utf8(request.host).ok();
    let port = str::from_utf8(request.port)
        .ok()
        .and_then(|p| p.parse().ok());
    let (Some(host), Some(port)) = (host, port) else {
        return Err(failed(CONNECTING)(io::Error::other("no address")));
    };
    let stream =
        connect(&Address::new(host, port), known, request.timeout).map_err(failed(CONNECTING))?;
    let mut stream = BufReader::new(stream);
    let mut out = Vec::new();
    let mut greetings = 1;

    if let Some(password) = request.password {
        let user = request.user.into_iter();
        let words = [b"AUTH".as_slice()]
            .into_iter()
            .chain(user)
            .chain([password]);
        encode_command(&words.map(<[u8]>::to_vec).collect::<Vec<_>>(), &mut out);
        greetings += 1;
    }

    let db = request.db.to_string().into_bytes();
    encode_command(&[b"SELECT".to_vec(), db], &mut out);
    write(stream.get_mut(), &out).map_err(failed(WRITING))?;

    // Awaited, or the keys would end up in another database.
    for _ in 0..greetings {
        reply(&mut stream).map_err(failed(READING))??;
    }

    out.clear();

    for parcel in parcels {
        // 0 would be for ever.
        let ttl = parcel.ttl.map_or(0, |ttl| ttl.max(1)).to_string();
        let mut command = vec![
            b"RESTORE".to_vec(),
            parcel.key.clone(),
            ttl.into_bytes(),
            parcel.payload.clone(),
        ];
        command.extend(request.replace.then(|| b"REPLACE".to_vec()));

        if asking {
            encode_command(&[b"ASKING".to_vec()], &mut out);
        }

        encode_command(&command, &mut out);
    }

    write(stream.get_mut(), &out).map_err(failed(WRITING))?;
    let mut outcome = Ok(());

    for parcel in parcels {
        if asking {
            reply(&mut stream).map_err(failed(READING))??;
        }

        match reply(&mut stream).map_err(failed(READING))? {
            Ok(()) => taken.push(parcel.key.clone()),
            Err(refusal) => outcome = outcome.and(Err(refusal)),
        }
    }

    outcome
}
