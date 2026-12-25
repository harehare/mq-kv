//! What client libraries send while connecting.

use super::table::ConnectionCmd;
use super::{Error, Result};
use crate::db::Bytes;
use crate::resp::Reply;
use crate::slot::key_slot;

/// Runs one command of this group.
pub(super) fn execute(command: ConnectionCmd, args: &[Bytes]) -> Result {
    match command {
        ConnectionCmd::Ping => match args {
            [_] => Ok(Reply::Simple("PONG")),
            [_, message] => Ok(Reply::Bulk(message.clone())),
            _ => Err(Error::Arity),
        },
        ConnectionCmd::Echo => match args {
            [_, message] => Ok(Reply::Bulk(message.clone())),
            _ => Err(Error::Arity),
        },
        ConnectionCmd::Hello => hello(args),
        ConnectionCmd::Select => match args {
            [_, db] if db == b"0" => Ok(Reply::ok()),
            _ => Err(Error::Other("ERR DB index is out of range")),
        },
        ConnectionCmd::Command => Ok(Reply::Array(Vec::new())),
        ConnectionCmd::Cluster => match args {
            [_, sub, key] if sub.eq_ignore_ascii_case(b"KEYSLOT") => {
                Ok(Reply::Int(key_slot(key).into()))
            }
            _ => Err(Error::Other("ERR only CLUSTER KEYSLOT key is supported")),
        },
        ConnectionCmd::Auth | ConnectionCmd::Quit | ConnectionCmd::Reset => {
            Err(Error::Other("ERR command is not allowed here"))
        }
    }
}

/// The server switches the protocol and fills in `proto`.
fn hello(args: &[Bytes]) -> Result {
    if let Some(version) = args.get(1)
        && version != b"2"
        && version != b"3"
    {
        return Ok(Reply::Error("NOPROTO unsupported protocol version".into()));
    }
    let text = |s: &str| Reply::Bulk(s.as_bytes().to_vec());
    Ok(Reply::Map(vec![
        text("server"),
        text("mq-kv"),
        text("version"),
        text(env!("CARGO_PKG_VERSION")),
        text("proto"),
        Reply::Int(2),
        text("mode"),
        text("standalone"),
        text("role"),
        text("master"),
    ]))
}
