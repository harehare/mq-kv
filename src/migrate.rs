//! `MIGRATE`: moving keys to another server.

#[cfg(not(target_arch = "wasm32"))]
mod send;
#[cfg(not(target_arch = "wasm32"))]
pub use send::{Parcel, send};

use std::time::Duration;

use crate::db::Bytes;
use crate::resp::number;

/// How long the other may be silent, unless told.
const TIMEOUT: Duration = Duration::from_secs(1);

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
