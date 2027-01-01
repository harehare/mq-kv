//! `--local`: a server of this process alone, for as long as the client runs.
//!
//! It listens on a free port of the loopback address, where others of this
//! machine could connect, so it takes a password that nothing else is told.

use std::hash::{BuildHasher, RandomState};
use std::io;
use std::path::PathBuf;
use std::sync::mpsc;
use std::thread::{self, JoinHandle};

use mq_kv::aof::{Aof, Fsync};
use mq_kv::server::{self, Config, Store};

use super::client::{Client, Server, Value};

pub struct Local {
    pub addr: String,
    pub password: String,
    server: JoinHandle<io::Result<()>>,
}

/// Every `RandomState` has keys of its own, from the randomness of the system.
fn password() -> String {
    let random = || RandomState::new().hash_one(0u8);
    format!("{:016x}{:016x}", random(), random())
}

impl Local {
    /// Starts one that keeps its data in `aof`, or forgets it on stopping.
    pub fn start(aof: Option<PathBuf>) -> io::Result<Self> {
        let listener = mio::net::TcpListener::bind(([127, 0, 0, 1], 0).into())?;
        let addr = listener.local_addr()?.to_string();
        let password = password();
        let secret = password.clone();
        let (ready, loaded) = mpsc::channel();
        // The store is made where it is used: it does not move between threads.
        let server = thread::spawn(move || {
            let mut config = Config {
                password: Some(secret),
                ..Config::default()
            };

            if let Some(path) = &aof {
                config.log.path.clone_from(path);
            }

            let auto = config.log.auto;
            let mut store = Store::new(config);

            if let Some(path) = &aof {
                let mut log = Aof::open(path, Fsync::default(), &mut store.dbs)?;
                log.auto = auto;
                store.set_aof(log);
            }

            if !store.dbs.is_empty() {
                store.confirm_loaded_data();
            }

            // Only a failure to load leaves this unsent.
            ready.send(()).map_err(io::Error::other)?;
            server::run(listener, store)
        });
        let local = Self {
            addr,
            password,
            server,
        };

        match loaded.recv() {
            Ok(()) => Ok(local),
            Err(_) => Err(local.ended().err().unwrap_or_else(gone)),
        }
    }

    /// How it is reached.
    fn server(&self) -> Server {
        Server {
            addr: self.addr.clone(),
            socket: None,
            tls: None,
            login: Some(vec![self.password.clone()]),
            resp3: false,
            follow: false,
        }
    }

    fn ended(self) -> io::Result<()> {
        self.server.join().map_err(|_| gone())?
    }

    /// Stops it once the log is on disk.
    pub fn stop(self) -> io::Result<()> {
        // One that stopped already, by `SHUTDOWN`, is not there to be asked.
        if let Ok(mut client) = Client::connect(self.server())
            && let Ok(Value::Error(e)) = client.call(&["SHUTDOWN"])
        {
            return Err(io::Error::other(e));
        }

        self.ended()
    }
}

fn gone() -> io::Error {
    io::Error::other("the local server stopped unexpectedly")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client(local: &Local) -> Client {
        Client::connect(local.server()).unwrap()
    }

    #[test]
    fn what_is_logged_is_there_again_and_only_one_writes() {
        let dir = std::env::temp_dir().join(format!("mq-kv-cli-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("local.aof");

        let first = Local::start(Some(path.clone())).unwrap();
        let anonymous = Server {
            login: None,
            ..first.server()
        };
        assert!(Client::connect(anonymous).is_err());
        assert_eq!(
            client(&first).call(&["SET", "k", "v"]).unwrap(),
            Value::Status("OK".into())
        );
        assert!(Local::start(Some(path.clone())).is_err());
        first.stop().unwrap();

        let second = Local::start(Some(path)).unwrap();
        assert_eq!(
            client(&second).call(&["GET", "k"]).unwrap(),
            Value::Bulk(b"v".to_vec())
        );
        second.stop().unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_dropped_connection_is_made_again_on_the_same_database() {
        let local = Local::start(None).unwrap();
        let mut kept = client(&local);
        kept.call(&["SELECT", "3"]).unwrap();
        kept.call(&["SET", "k", "v"]).unwrap();
        let killed = client(&local)
            .call(&["CLIENT", "KILL", "SKIPME", "yes"])
            .unwrap();
        assert_eq!(killed, Value::Int(1));
        // For the end of the connection to arrive.
        thread::sleep(std::time::Duration::from_millis(100));
        assert_eq!(
            kept.call(&["GET", "k"]).unwrap(),
            Value::Bulk(b"v".to_vec())
        );
        local.stop().unwrap();
    }
}
