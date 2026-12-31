//! Every command, as a type, with what the server needs to know before running
//! it. Modules match their commands exhaustively, so none can be forgotten.

use super::sort;
use std::collections::HashMap;
use std::sync::LazyLock;

use crate::hash::Trusted;
use crate::migrate::Request;

impl Command {
    /// `WATCH` reads keys, so access rules apply to it.
    pub(crate) fn is_watch(self) -> bool {
        self == Command::Transaction(TransactionCmd::Watch)
    }
}

/// What a command does, as access control sees it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Category {
    /// Only reads data.
    Read,
    /// May change data.
    Write,
    /// Manages the server.
    Admin,
    /// Publishes or subscribes.
    PubSub,
    /// Allowed to any authenticated user.
    Connection,
}

/// Which arguments are keys.
#[derive(Debug, Clone, Copy)]
pub enum Keys {
    /// No argument is a key.
    None,
    /// The first argument.
    First,
    /// The first two arguments.
    Two,
    /// Every argument.
    All,
    /// Every argument but the last.
    AllButLast,
    /// Key, value, key, value...
    Pairs,
    /// As many as the argument at this position says, after it.
    Counted(usize),
    /// As many key and value pairs as the first argument says, after it.
    CountedPairs,
    /// The first argument, then as many as the second says.
    Stored,
    /// The argument after the subcommand.
    Second,
    /// Every argument after the first.
    AllFromSecond,
    /// The third argument, or if that is empty, what follows `KEYS`.
    Migrated,
    /// The first argument, and where `STORE` says.
    Sorted,
    /// The first argument, and where `STORE` or `STOREDIST` says among the
    /// options, which start at this argument.
    Radius(usize),
    /// The first half of what follows `STREAMS`.
    Streams,
}

/// What `XGROUP` can do to a group.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum GroupVerb {
    /// Makes a group.
    Create,
    /// Moves where a group has read to.
    SetId,
    /// Removes a group.
    Destroy,
    /// Adds a consumer.
    CreateConsumer,
    /// Removes a consumer and what it had pending.
    DeleteConsumer,
}

impl GroupVerb {
    const ALL: [Self; 5] = [
        Self::Create,
        Self::SetId,
        Self::Destroy,
        Self::CreateConsumer,
        Self::DeleteConsumer,
    ];

    /// How it is written after `XGROUP`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Create => "CREATE",
            Self::SetId => "SETID",
            Self::Destroy => "DESTROY",
            Self::CreateConsumer => "CREATECONSUMER",
            Self::DeleteConsumer => "DELCONSUMER",
        }
    }

    /// The keyspace event of having done it.
    pub fn event(self) -> &'static str {
        match self {
            Self::Create => "xgroup-create",
            Self::SetId => "xgroup-setid",
            Self::Destroy => "xgroup-destroy",
            Self::CreateConsumer => "xgroup-createconsumer",
            Self::DeleteConsumer => "xgroup-delconsumer",
        }
    }

    /// Reads a name, in any case.
    pub fn parse(name: &[u8]) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|verb| name.eq_ignore_ascii_case(verb.name().as_bytes()))
    }
}

/// Where a command that may wait is told for how long.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Blocks {
    /// The last argument, in seconds.
    Last,
    /// The first argument, in seconds.
    First,
    /// The `BLOCK` option, in ms, without which it does not wait.
    Option,
}

/// Where `STREAMS` is in `XREAD` and `XREADGROUP`, passing over the options,
/// whose values may be that word too.
pub(crate) fn streams_at(args: &[Vec<u8>]) -> Option<usize> {
    let mut at = 1;

    loop {
        let word = args.get(at)?;

        if word.eq_ignore_ascii_case(b"STREAMS") {
            return Some(at);
        }

        at += if word.eq_ignore_ascii_case(b"GROUP") {
            3
        } else if word.eq_ignore_ascii_case(b"NOACK") {
            1
        } else {
            2
        };
    }
}

/// Which arguments are Pub/Sub channels.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Channels {
    /// No argument is a channel.
    None,
    /// The first argument.
    First,
    /// Every argument.
    All,
    /// All, as patterns.
    Patterns,
}

/// Whether the keys that a command looks up count as hits and misses. As in
/// Valkey, they do where it reads them, and not where it only changes them.
#[derive(Debug, Clone, Copy, PartialEq)]
enum CountsLookups {
    Ignored,
    Counted,
    /// Only with this word after the key and the value.
    With(&'static str),
    /// Only without any of these after the key.
    Without(&'static [&'static str]),
}

impl Keys {
    /// Where the keys are, as `COMMAND` gives it.
    pub fn positions(self) -> KeyPositions {
        let (first, last, step, movable) = match self {
            Keys::None => (0, 0, 0, false),
            Keys::First => (1, 1, 1, false),
            Keys::Second => (2, 2, 1, false),
            Keys::Two => (1, 2, 1, false),
            Keys::All => (1, -1, 1, false),
            Keys::AllButLast => (1, -2, 1, false),
            Keys::AllFromSecond => (2, -1, 1, false),
            Keys::Pairs => (1, -1, 2, false),
            Keys::Migrated => (3, 3, 1, true),
            Keys::Stored | Keys::Sorted | Keys::Radius(_) => (1, 1, 1, true),
            Keys::Counted(_) | Keys::CountedPairs | Keys::Streams => (0, 0, 0, true),
        };
        KeyPositions {
            first,
            last,
            step,
            movable,
        }
    }
}

/// What is known about a command before running it.
#[derive(Debug, Clone, Copy)]
pub struct Spec {
    /// Position in `COMMANDS`.
    pub index: usize,
    /// The command this describes.
    pub command: Command,
    /// Its name, in upper case.
    pub name: &'static str,
    /// Arguments including the name: exactly this many, or if negative, at least.
    arity: i8,
    /// What it does, for access control.
    pub category: Category,
    pub(crate) keys: Keys,
    /// Which arguments are channels.
    pub channels: Channels,
    /// Refused while memory is full.
    pub grows: bool,
    /// Whether it is in `@dangerous`.
    pub dangerous: bool,
    /// Whether it deletes keys, though it is one for administrators.
    pub deletes_keys: bool,
    /// Whether it takes about as long however much a key holds.
    pub fast: bool,
    /// Whether it may wait when it finds nothing, and where it says how long.
    pub blocks: Option<Blocks>,
    lookups: CountsLookups,
}

/// Where a command's keys are among its arguments.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct KeyPositions {
    /// The first one, 0 if there is no fixed one.
    pub first: i64,
    /// The last one, counting from the end if negative.
    pub last: i64,
    /// How far apart they are.
    pub step: i64,
    /// Whether it takes reading the arguments to know them all.
    pub movable: bool,
}

impl Spec {
    /// Whether the keys it looks up count as hits and misses.
    pub fn counts_lookups(&self, args: &[Vec<u8>]) -> bool {
        let has = |from: usize, word: &str| {
            let mut options = args.iter().skip(from);
            options.any(|a| a.eq_ignore_ascii_case(word.as_bytes()))
        };

        match self.lookups {
            CountsLookups::Ignored => false,
            CountsLookups::Counted => true,
            CountsLookups::With(word) => has(3, word),
            CountsLookups::Without(words) => !words.iter().any(|word| has(2, word)),
        }
    }

    /// Whether `count` arguments, the name included, are acceptable.
    pub fn accepts(&self, count: usize) -> bool {
        let wanted = usize::from(self.arity.unsigned_abs());

        if self.arity < 0 {
            count >= wanted
        } else {
            count == wanted
        }
    }

    /// Whether any of its arguments may be a key.
    pub fn takes_keys(&self) -> bool {
        !matches!(self.keys, Keys::None)
    }

    /// The number of arguments, as `COMMAND` gives it: negative for at least.
    pub fn arity(&self) -> i64 {
        self.arity.into()
    }

    /// The arguments that are keys.
    pub fn keys<'a>(&self, args: &'a [Vec<u8>]) -> impl Iterator<Item = &'a [u8]> {
        let (mut skip, mut step) = (1, 1);
        let mut destination = None;
        let counted = |at: usize| {
            args.get(at)
                .and_then(|n| std::str::from_utf8(n).ok()?.parse().ok())
                .unwrap_or(0)
        };
        let count = match self.keys {
            Keys::None => 0,
            Keys::First => 1,
            Keys::Two => 2,
            Keys::All => usize::MAX,
            Keys::AllButLast => args.len().saturating_sub(2),
            Keys::Pairs => {
                step = 2;
                usize::MAX
            }
            Keys::CountedPairs => {
                (skip, step) = (2, 2);
                counted(1)
            }
            Keys::Counted(at) => {
                skip = at + 1;
                counted(at)
            }
            Keys::Migrated => {
                let (from, count) = Request::keys_in(args);
                skip = from;
                count
            }
            Keys::Stored => {
                destination = args.get(1);
                skip = 3;
                counted(2)
            }
            Keys::AllFromSecond => {
                skip = 2;
                usize::MAX
            }
            Keys::Sorted => {
                let options = args.get(2..).map(sort::Options::parse);
                destination = options.and_then(Result::ok).and_then(|o| o.store);
                1
            }
            Keys::Radius(options) => {
                let mut words = args.get(options..).unwrap_or_default().windows(2);
                let stores = |word: &[u8]| {
                    word.eq_ignore_ascii_case(b"STORE") || word.eq_ignore_ascii_case(b"STOREDIST")
                };
                destination = words.rfind(|pair| stores(&pair[0])).map(|pair| &pair[1]);
                1
            }
            Keys::Second => {
                skip = 2;
                1
            }
            Keys::Streams => streams_at(args).map_or(0, |at| {
                skip = at + 1;
                (args.len() - skip) / 2
            }),
        };

        destination
            .into_iter()
            .chain(args.iter().skip(skip).step_by(step).take(count))
            .map(Vec::as_slice)
    }
}

/// A `Spec` before it has a name.
#[derive(Clone, Copy)]
struct Shape {
    arity: i8,
    category: Category,
    keys: Keys,
    channels: Channels,
    grows: bool,
    dangerous: bool,
    fast: bool,
    blocks: Option<Blocks>,
    lookups: CountsLookups,
}

impl Shape {
    const fn new(arity: i8, category: Category, keys: Keys) -> Self {
        Self {
            arity,
            category,
            keys,
            channels: Channels::None,
            grows: false,
            dangerous: matches!(category, Category::Admin),
            fast: false,
            blocks: None,
            lookups: match category {
                Category::Read => CountsLookups::Counted,
                _ => CountsLookups::Ignored,
            },
        }
    }

    const fn lookups(mut self, lookups: CountsLookups) -> Self {
        self.lookups = lookups;
        self
    }

    const fn keys(mut self, keys: Keys) -> Self {
        self.keys = keys;
        self
    }

    const fn channels(mut self, channels: Channels) -> Self {
        self.channels = channels;
        self
    }

    const fn grows(mut self) -> Self {
        self.grows = true;
        self
    }

    const fn dangerous(mut self) -> Self {
        self.dangerous = true;
        self
    }

    const fn fast(mut self) -> Self {
        self.fast = true;
        self
    }

    const fn blocks(mut self, timeout: Blocks) -> Self {
        self.blocks = Some(timeout);
        self
    }

    const fn named(self, command: Command, name: &'static str) -> Spec {
        Spec {
            index: 0,
            command,
            name,
            arity: self.arity,
            category: self.category,
            keys: self.keys,
            channels: self.channels,
            grows: self.grows,
            dangerous: self.dangerous,
            deletes_keys: false,
            fast: self.fast,
            blocks: self.blocks,
            lookups: self.lookups,
        }
    }
}

const fn read(arity: i8) -> Shape {
    Shape::new(arity, Category::Read, Keys::First)
}

const fn write(arity: i8) -> Shape {
    Shape::new(arity, Category::Write, Keys::First)
}

const fn admin(arity: i8) -> Shape {
    Shape::new(arity, Category::Admin, Keys::None)
}

const fn connection(arity: i8) -> Shape {
    Shape::new(arity, Category::Connection, Keys::None)
}

const fn pubsub(arity: i8) -> Shape {
    Shape::new(arity, Category::PubSub, Keys::None)
}

macro_rules! commands {
    ($($group:ident($kind:ident) { $($variant:ident = $name:literal: $shape:expr,)* })*) => {
        $(
            #[derive(Debug, Clone, Copy, PartialEq)]
            /// The commands of one group.
        pub enum $kind {
                $(
                #[doc = $name]
                $variant,
            )*
            }
        )*

        #[derive(Debug, Clone, Copy, PartialEq)]
        /// Every command, grouped by the module that runs it.
        pub enum Command {
            $(
                /// A command of this group.
                $group($kind),
            )*
        }

        /// Every command.
        pub const COMMANDS: &[Spec] = &{
            let mut specs = [$($($shape.named(Command::$group($kind::$variant), $name),)*)*];
            let mut index = 0;

            while index < specs.len() {
                specs[index].index = index;
                index += 1;
            }

            specs
        };
    };
}

commands! {
    Connection(ConnectionCmd) {
        Ping = "PING": connection(-1).fast(),
        Echo = "ECHO": connection(2).fast(),
        Hello = "HELLO": connection(-1).fast(),
        Auth = "AUTH": connection(-2).fast(),
        Quit = "QUIT": connection(-1).fast(),
        Reset = "RESET": connection(1).fast(),
        Select = "SELECT": connection(2).fast(),
        Command = "COMMAND": connection(-1),
        Cluster = "CLUSTER": connection(-2),
        Asking = "ASKING": connection(1).fast(),
        Readonly = "READONLY": connection(1).fast(),
        Readwrite = "READWRITE": connection(1).fast(),
    }
    Server(ServerCmd) {
        Client = "CLIENT": connection(-2),
        Acl = "ACL": admin(-2),
        Config = "CONFIG": admin(-2),
        Info = "INFO": admin(-1),
        Time = "TIME": connection(1).fast(),
        Slowlog = "SLOWLOG": admin(-2),
        Hotkeys = "HOTKEYS": admin(-2),
        Commandlog = "COMMANDLOG": admin(-2),
        Latency = "LATENCY": admin(-2),
        Monitor = "MONITOR": admin(1),
        Save = "SAVE": admin(1),
        Bgsave = "BGSAVE": admin(-1),
        Lastsave = "LASTSAVE": admin(1).fast(),
        Module = "MODULE": admin(-2),
        Bgrewriteaof = "BGREWRITEAOF": admin(1),
        Replicaof = "REPLICAOF": admin(3),
        Slaveof = "SLAVEOF": admin(3),
        Failover = "FAILOVER": admin(-1),
        Shutdown = "SHUTDOWN": admin(-1),
        Role = "ROLE": admin(1).fast(),
        Sync = "SYNC": admin(-1),
        Vote = "VOTE": admin(6),
        Leader = "LEADER": admin(-3),
        Wait = "WAIT": connection(3),
        Waitaof = "WAITAOF": connection(4),
    }
    PubSub(PubSubCmd) {
        Subscribe = "SUBSCRIBE": pubsub(-2).channels(Channels::All),
        Unsubscribe = "UNSUBSCRIBE": pubsub(-1),
        Psubscribe = "PSUBSCRIBE": pubsub(-2).channels(Channels::Patterns),
        Punsubscribe = "PUNSUBSCRIBE": pubsub(-1),
        Publish = "PUBLISH": pubsub(3).channels(Channels::First).fast(),
        Pubsub = "PUBSUB": pubsub(-2),
        Ssubscribe = "SSUBSCRIBE": pubsub(-2).channels(Channels::All),
        Sunsubscribe = "SUNSUBSCRIBE": pubsub(-1),
        Spublish = "SPUBLISH": pubsub(3).channels(Channels::First).fast(),
    }
    Transaction(TransactionCmd) {
        Multi = "MULTI": connection(1).fast(),
        Exec = "EXEC": connection(-1),
        Discard = "DISCARD": connection(1).fast(),
        // Checked against the user's keys, unlike other connection commands.
        Watch = "WATCH": read(-2).keys(Keys::All).fast(),
        Unwatch = "UNWATCH": connection(1).fast(),
    }
    Keys(KeyCmd) {
        Del = "DEL": write(-2).keys(Keys::All),
        Unlink = "UNLINK": write(-2).keys(Keys::All).fast(),
        Exists = "EXISTS": read(-2).keys(Keys::All).fast(),
        Touch = "TOUCH": read(-2).keys(Keys::All).fast(),
        Type = "TYPE": read(2).fast(),
        Dbsize = "DBSIZE": read(1).keys(Keys::None).fast(),
        Flushdb = "FLUSHDB": write(-1).keys(Keys::None).dangerous(),
        Move = "MOVE": write(-3).fast(),
        Swapdb = "SWAPDB": write(3).keys(Keys::None).dangerous().fast(),
        Flushall = "FLUSHALL": write(-1).keys(Keys::None).dangerous(),
        Keys = "KEYS": read(2).keys(Keys::None).dangerous(),
        Scan = "SCAN": read(-2).keys(Keys::None),
        Rename = "RENAME": write(3).keys(Keys::Two),
        Renamenx = "RENAMENX": write(3).keys(Keys::Two).fast(),
        Expire = "EXPIRE": write(-3).fast(),
        Pexpire = "PEXPIRE": write(-3).fast(),
        Expireat = "EXPIREAT": write(-3).fast(),
        Pexpireat = "PEXPIREAT": write(-3).fast(),
        Persist = "PERSIST": write(2).fast(),
        Ttl = "TTL": read(2).fast(),
        Pttl = "PTTL": read(2).fast(),
        Expiretime = "EXPIRETIME": read(2).fast(),
        Pexpiretime = "PEXPIRETIME": read(2).fast(),
        Randomkey = "RANDOMKEY": read(1).keys(Keys::None),
        Copy = "COPY": write(-3).keys(Keys::Two).grows().lookups(CountsLookups::Counted),
        Dump = "DUMP": read(2),
        Restore = "RESTORE": write(-4).grows().dangerous(),
        Migrate = "MIGRATE": write(-6).keys(Keys::Migrated).dangerous(),
    }
    String(StringCmd) {
        Get = "GET": read(2).fast(),
        Set = "SET": write(-3).grows().lookups(CountsLookups::With("GET")),
        Setnx = "SETNX": write(3).grows().fast(),
        Setex = "SETEX": write(4).grows(),
        Psetex = "PSETEX": write(4).grows(),
        Getset = "GETSET": write(3).grows().lookups(CountsLookups::Counted).fast(),
        Getdel = "GETDEL": write(2).lookups(CountsLookups::Counted).fast(),
        Getrange = "GETRANGE": read(4),
        Setrange = "SETRANGE": write(4).grows(),
        Mget = "MGET": read(-2).keys(Keys::All).fast(),
        Mset = "MSET": write(-3).keys(Keys::Pairs).grows(),
        Incr = "INCR": write(2).grows().fast(),
        Decr = "DECR": write(2).grows().fast(),
        Incrby = "INCRBY": write(3).grows().fast(),
        Decrby = "DECRBY": write(3).grows().fast(),
        Append = "APPEND": write(3).grows().fast(),
        Strlen = "STRLEN": read(2).fast(),
        Msetnx = "MSETNX": write(-3).keys(Keys::Pairs).grows(),
        Msetex = "MSETEX": write(-4).keys(Keys::CountedPairs).grows(),
        Substr = "SUBSTR": read(4),
        Getex = "GETEX": write(-2).lookups(CountsLookups::Counted).fast(),
        Lcs = "LCS": read(-3).keys(Keys::Two),
        Delex = "DELEX": write(4).fast(),
        Increx = "INCREX": write(-2).grows().fast(),
        Delifeq = "DELIFEQ": write(3).fast(),
        Incrbyfloat = "INCRBYFLOAT": write(3).grows().fast(),
    }
    PathHash(PathHashCmd) {
        Phset = "PHSET": write(-7).grows().fast(),
        Phmset = "PHMSET": write(-7).grows().fast(),
        Phget = "PHGET": read(-4).fast(),
        Phmget = "PHMGET": read(-6).fast(),
        Phgetall = "PHGETALL": read(3),
        Phdel = "PHDEL": write(-3),
        Phpathdel = "PHPATHDEL": write(-3),
        Phpathexists = "PHPATHEXISTS": read(3).fast(),
        Phpathcount = "PHPATHCOUNT": read(-2),
        Phpathscan = "PHPATHSCAN": read(-3),
        Phprefixes = "PHPREFIXES": read(-3),
        Phscan = "PHSCAN": read(-4),
    }
    Hash(HashCmd) {
        Hset = "HSET": write(-4).grows().fast(),
        Hsetnx = "HSETNX": write(4).grows().fast(),
        Hmset = "HMSET": write(-4).grows().fast(),
        Hgetdel = "HGETDEL": write(-5).fast(),
        Hget = "HGET": read(3).fast(),
        Hmget = "HMGET": read(-3).fast(),
        Hdel = "HDEL": write(-3).fast(),
        Hgetall = "HGETALL": read(2),
        Hlen = "HLEN": read(2).fast(),
        Hstrlen = "HSTRLEN": read(3).fast(),
        Hexists = "HEXISTS": read(3).fast(),
        Hkeys = "HKEYS": read(2),
        Hvals = "HVALS": read(2),
        Hincrby = "HINCRBY": write(4).grows().fast(),
        Hscan = "HSCAN": read(-3),
        Hrandfield = "HRANDFIELD": read(-2),
        Hexpire = "HEXPIRE": write(-6).fast(),
        Hpexpire = "HPEXPIRE": write(-6).fast(),
        Hexpireat = "HEXPIREAT": write(-6).fast(),
        Hpexpireat = "HPEXPIREAT": write(-6).fast(),
        Httl = "HTTL": read(-5).fast(),
        Hpttl = "HPTTL": read(-5).fast(),
        Hexpiretime = "HEXPIRETIME": read(-5).fast(),
        Hpexpiretime = "HPEXPIRETIME": read(-5).fast(),
        Hpersist = "HPERSIST": write(-5).fast(),
        Hsetex = "HSETEX": write(-6).grows().fast(),
        Hgetex = "HGETEX": write(-5).lookups(CountsLookups::Counted).fast(),
        Hincrbyfloat = "HINCRBYFLOAT": write(4).grows().fast(),
    }
    List(ListCmd) {
        Lpush = "LPUSH": write(-3).grows().fast(),
        Rpush = "RPUSH": write(-3).grows().fast(),
        Lpop = "LPOP": write(-2).fast(),
        Rpop = "RPOP": write(-2).fast(),
        Llen = "LLEN": read(2).fast(),
        Lpos = "LPOS": read(-3),
        Lrange = "LRANGE": read(4),
        Lindex = "LINDEX": read(3),
        Lset = "LSET": write(4).grows(),
        Lrem = "LREM": write(4),
        Ltrim = "LTRIM": write(4),
        Lpushx = "LPUSHX": write(-3).grows().fast(),
        Rpushx = "RPUSHX": write(-3).grows().fast(),
        Linsert = "LINSERT": write(5).grows(),
        Lmove = "LMOVE": write(5).keys(Keys::Two).grows(),
        Rpoplpush = "RPOPLPUSH": write(3).keys(Keys::Two).grows(),
        Blpop = "BLPOP": write(-3).keys(Keys::AllButLast).blocks(Blocks::Last),
        Brpop = "BRPOP": write(-3).keys(Keys::AllButLast).blocks(Blocks::Last),
        Blmove = "BLMOVE": write(6).keys(Keys::Two).grows().blocks(Blocks::Last),
        Brpoplpush = "BRPOPLPUSH": write(4).keys(Keys::Two).grows().blocks(Blocks::Last),
        Lmpop = "LMPOP": write(-4).keys(Keys::Counted(1)),
        Blmpop = "BLMPOP": write(-5).keys(Keys::Counted(2)).blocks(Blocks::First),
    }
    Geo(GeoCmd) {
        Geoadd = "GEOADD": write(-5).grows(),
        Geopos = "GEOPOS": read(-2),
        Geohash = "GEOHASH": read(-2),
        Geodist = "GEODIST": read(-4),
        Georadius = "GEORADIUS": write(-6).keys(Keys::Radius(6)).grows().lookups(CountsLookups::Counted),
        GeoradiusRo = "GEORADIUS_RO": read(-6),
        Georadiusbymember = "GEORADIUSBYMEMBER": write(-5).keys(Keys::Radius(5)).grows().lookups(CountsLookups::Counted),
        GeoradiusbymemberRo = "GEORADIUSBYMEMBER_RO": read(-5),
        Geosearch = "GEOSEARCH": read(-7),
        Geosearchstore = "GEOSEARCHSTORE": write(-8).keys(Keys::Two).grows().lookups(CountsLookups::Counted),
    }
    Hll(HllCmd) {
        Pfadd = "PFADD": write(-2).grows().fast(),
        Pfcount = "PFCOUNT": read(-2).keys(Keys::All),
        Pfmerge = "PFMERGE": write(-2).keys(Keys::All).grows().lookups(CountsLookups::Counted),
    }
    Set(SetCmd) {
        Sadd = "SADD": write(-3).grows().fast(),
        Srem = "SREM": write(-3).fast(),
        Spop = "SPOP": write(-2).fast(),
        Smembers = "SMEMBERS": read(2),
        Sismember = "SISMEMBER": read(-3).fast(),
        Scard = "SCARD": read(2).fast(),
        Sinter = "SINTER": read(-2).keys(Keys::All),
        Sunion = "SUNION": read(-2).keys(Keys::All),
        Sdiff = "SDIFF": read(-2).keys(Keys::All),
        Sscan = "SSCAN": read(-3),
        Srandmember = "SRANDMEMBER": read(-2),
        Sintercard = "SINTERCARD": read(-3).keys(Keys::Counted(1)),
        Smismember = "SMISMEMBER": read(-3).fast(),
        Smove = "SMOVE": write(4).keys(Keys::Two).fast(),
        Sinterstore = "SINTERSTORE": write(-3).keys(Keys::All).grows().lookups(CountsLookups::Counted),
        Sunionstore = "SUNIONSTORE": write(-3).keys(Keys::All).grows().lookups(CountsLookups::Counted),
        Sdiffstore = "SDIFFSTORE": write(-3).keys(Keys::All).grows().lookups(CountsLookups::Counted),
    }
    ZSet(ZSetCmd) {
        Zadd = "ZADD": write(-4).grows().fast(),
        Zrem = "ZREM": write(-3).fast(),
        Zscore = "ZSCORE": read(3).fast(),
        Zmscore = "ZMSCORE": read(-3).fast(),
        Zcard = "ZCARD": read(2).fast(),
        Zcount = "ZCOUNT": read(4).fast(),
        Zrange = "ZRANGE": read(-4),
        Zrangebyscore = "ZRANGEBYSCORE": read(-4),
        Zrank = "ZRANK": read(-3).fast(),
        Zincrby = "ZINCRBY": write(4).grows().fast(),
        Zpopmin = "ZPOPMIN": write(-2).fast(),
        Zpopmax = "ZPOPMAX": write(-2).fast(),
        Zscan = "ZSCAN": read(-3),
        Zrevrangebyscore = "ZREVRANGEBYSCORE": read(-4),
        Zunion = "ZUNION": read(-3).keys(Keys::Counted(1)),
        Zinter = "ZINTER": read(-3).keys(Keys::Counted(1)),
        Zdiff = "ZDIFF": read(-3).keys(Keys::Counted(1)),
        Zunionstore = "ZUNIONSTORE": write(-4).keys(Keys::Stored).grows().lookups(CountsLookups::Counted),
        Zinterstore = "ZINTERSTORE": write(-4).keys(Keys::Stored).grows().lookups(CountsLookups::Counted),
        Zdiffstore = "ZDIFFSTORE": write(-4).keys(Keys::Stored).grows().lookups(CountsLookups::Counted),
        Zrevrange = "ZREVRANGE": read(-4),
        Zrevrank = "ZREVRANK": read(-3).fast(),
        Zremrangebyrank = "ZREMRANGEBYRANK": write(4),
        Zremrangebyscore = "ZREMRANGEBYSCORE": write(4),
        Bzpopmin = "BZPOPMIN": write(-3).keys(Keys::AllButLast).blocks(Blocks::Last).fast(),
        Bzpopmax = "BZPOPMAX": write(-3).keys(Keys::AllButLast).blocks(Blocks::Last).fast(),
        Zmpop = "ZMPOP": write(-4).keys(Keys::Counted(1)),
        Bzmpop = "BZMPOP": write(-5).keys(Keys::Counted(2)).blocks(Blocks::First),
        Zrandmember = "ZRANDMEMBER": read(-2),
        Zrangestore = "ZRANGESTORE": write(-5).keys(Keys::Two).grows().lookups(CountsLookups::Counted),
        Zlexcount = "ZLEXCOUNT": read(4).fast(),
        Zrangebylex = "ZRANGEBYLEX": read(-4),
        Zrevrangebylex = "ZREVRANGEBYLEX": read(-4),
        Zremrangebylex = "ZREMRANGEBYLEX": write(4),
        Zintercard = "ZINTERCARD": read(-3).keys(Keys::Counted(1)),
    }
    Stream(StreamCmd) {
        Xadd = "XADD": write(-5).grows().fast(),
        Xlen = "XLEN": read(2).fast(),
        Xrange = "XRANGE": read(-4),
        Xrevrange = "XREVRANGE": read(-4),
        Xdel = "XDEL": write(-3).fast(),
        Xdelex = "XDELEX": write(-5).fast(),
        Xackdel = "XACKDEL": write(-6).fast(),
        Xtrim = "XTRIM": write(-4),
        Xsetid = "XSETID": write(-3).grows().fast(),
        Xcfgset = "XCFGSET": write(-2).fast(),
        Xread = "XREAD": read(-4).keys(Keys::Streams).blocks(Blocks::Option),
        Xgroup = "XGROUP": write(-2).keys(Keys::Second).grows(),
        Xreadgroup = "XREADGROUP": write(-7).keys(Keys::Streams).blocks(Blocks::Option).lookups(CountsLookups::Counted),
        Xack = "XACK": write(-4).lookups(CountsLookups::Counted).fast(),
        Xpending = "XPENDING": read(-3),
        Xclaim = "XCLAIM": write(-6).lookups(CountsLookups::Counted).fast(),
        Xautoclaim = "XAUTOCLAIM": write(-6).lookups(CountsLookups::Counted).fast(),
        Xinfo = "XINFO": read(-2).keys(Keys::Second),
    }
    Bitmap(BitCmd) {
        Setbit = "SETBIT": write(4).grows(),
        Getbit = "GETBIT": read(3).fast(),
        Bitcount = "BITCOUNT": read(-2),
        Bitpos = "BITPOS": read(-3),
        Bitop = "BITOP": write(-4).keys(Keys::AllFromSecond).grows().lookups(CountsLookups::Counted),
        Bitfield = "BITFIELD": write(-2).grows().lookups(CountsLookups::Without(&["SET", "INCRBY"])),
        BitfieldRo = "BITFIELD_RO": read(-2).fast(),
    }
    Inspect(InspectCmd) {
        Object = "OBJECT": read(-2).keys(Keys::Second),
        MemoryOf = "MEMORY": read(-2).keys(Keys::Second),
    }
    Sort(SortCmd) {
        Sort = "SORT": write(-2).keys(Keys::Sorted).grows().dangerous().lookups(CountsLookups::Counted),
        SortRo = "SORT_RO": read(-2).dangerous(),
    }
    Markdown(MarkdownCmd) {
        Set = "MD.SET": write(3).grows(),
        Get = "MD.GET": read(2).fast(),
        Toc = "MD.TOC": read(2),
        Section = "MD.SECTION": read(3),
        Append = "MD.APPEND": write(4).grows(),
        Query = "MD.QUERY": read(3),
    }
    Memory(MemoryCmd) {
        Add = "MEM.ADD": write(-3).grows(),
        // Records that a note was used, which a reader is allowed to do.
        Search = "MEM.SEARCH": read(-3),
        Get = "MEM.GET": read(3).fast(),
        Del = "MEM.DEL": write(-3),
        Len = "MEM.LEN": read(2).fast(),
        Restore = "MEM.RESTORE": write(-9).grows(),
        Touch = "MEM.TOUCH": write(-3),
        Seq = "MEM.SEQ": write(3),
    }
    Script(ScriptCmd) {
        Eval = "MQ.EVAL": write(-3).keys(Keys::Counted(2)).grows(),
        Evalsha = "MQ.EVALSHA": write(-3).keys(Keys::Counted(2)).grows(),
        // Keeps scripts and no data, so a replica takes it too.
        Script = "MQ.SCRIPT": read(-2).keys(Keys::None),
    }
}

/// The length of the longest command name, so that none is ever too long to be
/// found.
const MAX_NAME: usize = {
    let mut longest = 0;
    let mut i = 0;

    while i < COMMANDS.len() {
        if COMMANDS[i].name.len() > longest {
            longest = COMMANDS[i].name.len();
        }

        i += 1;
    }

    longest
};

/// Commands that `ACL` can allow or refuse together, as `@name`.
#[derive(Debug)]
pub struct Group {
    /// Without the `@`.
    pub name: &'static str,
    /// With it.
    pub category: &'static str,
    holds: fn(&Spec) -> bool,
}

impl PartialEq for Group {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Group {
    /// Finds a group by name, in any case.
    pub fn named(name: &str) -> Option<&'static Self> {
        GROUPS.iter().find(|g| g.name.eq_ignore_ascii_case(name))
    }

    /// Whether a command is in it.
    pub fn holds(&self, spec: &Spec) -> bool {
        (self.holds)(spec)
    }

    /// The names of its commands, in lower case. One that only does something
    /// with a subcommand is there as `name|subcommand`.
    pub fn commands(&self) -> Vec<String> {
        let mut names = Vec::new();

        for spec in COMMANDS {
            let subcommands = spec.command.subcommands();
            let alone = subcommands.is_empty() || spec.accepts(1);

            if alone && self.holds(spec) {
                names.push(spec.name.to_lowercase());
            }

            let held = subcommands
                .iter()
                .filter(|sub| self.holds(&spec.with_subcommand(sub.as_bytes())));
            names.extend(held.map(|sub| spec.full_name(sub)));
        }

        names
    }
}

/// Every group but `@all`.
pub static GROUPS: &[Group] = {
    const fn group(category: &'static str, holds: fn(&Spec) -> bool) -> Group {
        Group {
            name: category.split_at(1).1,
            category,
            holds,
        }
    }

    &[
        // As in Valkey, `WATCH` and `INFO` have to be allowed apart from these.
        group("@read", |c| {
            c.category == Category::Read && !c.command.is_watch()
        }),
        group("@write", |c| {
            c.category == Category::Write || c.deletes_keys
        }),
        group("@admin", |c| {
            let info = matches!(c.command, Command::Server(ServerCmd::Info));
            c.category == Category::Admin && !info
        }),
        group("@pubsub", |c| c.category == Category::PubSub),
        // As in Valkey: all that `CLIENT` does, and nothing of `CLUSTER`.
        group("@connection", |c| {
            let client = matches!(c.command, Command::Server(ServerCmd::Client));
            let cluster = matches!(c.command, Command::Connection(ConnectionCmd::Cluster));
            client || c.category == Category::Connection && !cluster
        }),
        group("@dangerous", |c| c.dangerous),
        group("@fast", |c| c.fast),
        group("@slow", |c| !c.fast),
        group("@blocking", |c| {
            let waits = matches!(
                c.command,
                Command::Server(ServerCmd::Wait | ServerCmd::Waitaof)
            );
            waits || c.blocks.is_some()
        }),
        group("@keyspace", |c| {
            let keys = matches!(
                c.command,
                Command::Keys(_) | Command::Inspect(InspectCmd::Object)
            );
            keys || c.deletes_keys
        }),
        group("@string", |c| matches!(c.command, Command::String(_))),
        group("@hash", |c| matches!(c.command, Command::Hash(_))),
        group("@list", |c| {
            matches!(c.command, Command::List(_) | Command::Sort(_))
        }),
        group("@set", |c| {
            matches!(c.command, Command::Set(_) | Command::Sort(_))
        }),
        group("@sortedset", |c| {
            matches!(c.command, Command::ZSet(_) | Command::Sort(_))
        }),
        group("@stream", |c| matches!(c.command, Command::Stream(_))),
        group("@bitmap", |c| matches!(c.command, Command::Bitmap(_))),
        group("@hyperloglog", |c| matches!(c.command, Command::Hll(_))),
        group("@geo", |c| matches!(c.command, Command::Geo(_))),
        group("@transaction", |c| {
            matches!(c.command, Command::Transaction(_))
        }),
        group("@scripting", |c| matches!(c.command, Command::Script(_))),
        group("@markdown", |c| matches!(c.command, Command::Markdown(_))),
        group("@memory", |c| matches!(c.command, Command::Memory(_))),
        group("@pathhash", |c| matches!(c.command, Command::PathHash(_))),
    ]
};

/// Finds a command by name, in any case.
pub fn lookup(name: &[u8]) -> Option<&'static Spec> {
    static BY_NAME: LazyLock<HashMap<&'static [u8], &'static Spec, Trusted>> =
        LazyLock::new(|| COMMANDS.iter().map(|c| (c.name.as_bytes(), c)).collect());
    let mut upper = [0; MAX_NAME];
    let upper = upper.get_mut(..name.len())?;
    upper.copy_from_slice(name);
    upper.make_ascii_uppercase();
    BY_NAME.get(&*upper).copied()
}

/// Like `lookup`, but what `CLIENT` does to others is for administrators, and
/// `ACL WHOAMI` is for everyone.
pub fn classify(args: &[Vec<u8>]) -> Option<Spec> {
    let spec = lookup(args.first()?)?;
    Some(args.get(1).map_or(*spec, |sub| spec.with_subcommand(sub)))
}

impl Spec {
    /// What is known of it when it is sent with `sub`.
    pub fn with_subcommand(&self, sub: &[u8]) -> Self {
        let mut spec = *self;
        let is = |name: &str| sub.eq_ignore_ascii_case(name.as_bytes());

        match spec.command {
            Command::Server(ServerCmd::Client)
                if ["LIST", "KILL", "PAUSE", "UNPAUSE", "UNBLOCK", "NO-EVICT"]
                    .into_iter()
                    .any(is) =>
            {
                spec.category = Category::Admin;
                spec.dangerous = true;
            }
            // What changes the cluster is for those who run it.
            Command::Connection(ConnectionCmd::Cluster)
                if [
                    "ADDSLOTS",
                    "ADDSLOTSRANGE",
                    "BUMPEPOCH",
                    "DELSLOTS",
                    "DELSLOTSRANGE",
                    "FAILOVER",
                    "FLUSHSLOT",
                    "FLUSHSLOTS",
                    "FORGET",
                    // It names keys, whatever the patterns of the user.
                    "GETKEYSINSLOT",
                    "GOSSIP",
                    "MEET",
                    "MFSTART",
                    "REPLICAS",
                    "COUNT-FAILURE-REPORTS",
                    "MIGRATESLOTS",
                    "CANCELSLOTMIGRATIONS",
                    "GETSLOTMIGRATIONS",
                    "SYNCSLOTS",
                    "PUBLISH",
                    "REPLICATE",
                    "RESET",
                    "SAVECONFIG",
                    "SET-CONFIG-EPOCH",
                    "SETSLOT",
                    "VOTE-REQUEST",
                ]
                .into_iter()
                .any(is) =>
            {
                spec.category = Category::Admin;
                spec.dangerous = true;
                spec.deletes_keys = is("FLUSHSLOT") || is("FLUSHSLOTS");
            }
            // Making and filling a group takes memory; the rest frees it.
            Command::Stream(StreamCmd::Xgroup) if !(is("CREATE") || is("CREATECONSUMER")) => {
                spec.grows = false;
            }
            Command::Server(ServerCmd::Acl) if is("WHOAMI") => {
                spec.category = Category::Connection;
                spec.dangerous = false;
            }
            _ => {}
        }

        spec
    }

    /// The subcommand that `args` asks for, if there is such a one.
    pub fn subcommand(&self, args: &[Vec<u8>]) -> Option<&'static str> {
        let given = args.get(1)?;
        let mut known = self.command.subcommands().iter().copied();
        known.find(|sub| given.eq_ignore_ascii_case(sub.as_bytes()))
    }

    /// `name|subcommand`, in lower case.
    pub fn full_name(&self, subcommand: &str) -> String {
        format!("{}|{subcommand}", self.name).to_lowercase()
    }
}

impl Command {
    /// The subcommands it takes, in upper case; empty if it takes none.
    pub fn subcommands(self) -> &'static [&'static str] {
        match self {
            Self::Connection(ConnectionCmd::Command) => &[
                "COUNT",
                "DOCS",
                "GETKEYS",
                "GETKEYSANDFLAGS",
                "HELP",
                "INFO",
                "LIST",
            ],
            Self::Connection(ConnectionCmd::Cluster) => &[
                "ADDSLOTS",
                "ADDSLOTSRANGE",
                "BUMPEPOCH",
                "COUNTKEYSINSLOT",
                "COUNT-FAILURE-REPORTS",
                "DELSLOTS",
                "DELSLOTSRANGE",
                "FAILOVER",
                "FLUSHSLOT",
                "FLUSHSLOTS",
                "FORGET",
                "GETKEYSINSLOT",
                "GOSSIP",
                "HELP",
                "INFO",
                "KEYSLOT",
                "MEET",
                "MFSTART",
                "MIGRATESLOTS",
                "CANCELSLOTMIGRATIONS",
                "GETSLOTMIGRATIONS",
                "SYNCSLOTS",
                "MYID",
                "MYSHARDID",
                "NODES",
                "PUBLISH",
                "REPLICAS",
                "REPLICATE",
                "RESET",
                "SAVECONFIG",
                "SET-CONFIG-EPOCH",
                "SETSLOT",
                "SHARDS",
                "SLOTS",
                "VOTE-REQUEST",
            ],
            Self::Server(ServerCmd::Client) => &[
                "CACHING",
                "CAPA",
                "GETNAME",
                "GETREDIR",
                "HELP",
                "ID",
                "IMPORT-SOURCE",
                "INFO",
                "KILL",
                "LIST",
                "NO-EVICT",
                "NO-TOUCH",
                "PAUSE",
                "REPLY",
                "SETINFO",
                "SETNAME",
                "TRACKING",
                "TRACKINGINFO",
                "UNBLOCK",
                "UNPAUSE",
            ],
            Self::Server(ServerCmd::Acl) => &[
                "CAT", "DELROLE", "DELUSER", "DIGEST", "DRYRUN", "GENPASS", "GETROLE", "GETUSER",
                "HELP", "LIST", "LOAD", "LOG", "ROLES", "SAVE", "SETROLE", "SETUSER", "USERS",
                "WHOAMI",
            ],
            Self::Server(ServerCmd::Config) => {
                &["GET", "HELP", "INFO", "RESETSTAT", "REWRITE", "SET"]
            }
            Self::Server(ServerCmd::Slowlog | ServerCmd::Commandlog) => {
                &["GET", "HELP", "LEN", "RESET"]
            }
            Self::Server(ServerCmd::Hotkeys) => &["GET", "HELP", "RESET"],
            Self::Server(ServerCmd::Latency) => &[
                "DOCTOR",
                "GRAPH",
                "HELP",
                "HISTOGRAM",
                "HISTORY",
                "LATEST",
                "RESET",
            ],
            Self::Server(ServerCmd::Module) => &["HELP", "LIST"],
            Self::PubSub(PubSubCmd::Pubsub) => &[
                "CHANNELS",
                "HELP",
                "NUMPAT",
                "NUMSUB",
                "SHARDCHANNELS",
                "SHARDNUMSUB",
            ],
            Self::Stream(StreamCmd::Xgroup) => &[
                "CREATE",
                "CREATECONSUMER",
                "DELCONSUMER",
                "DESTROY",
                "HELP",
                "SETID",
            ],
            Self::Stream(StreamCmd::Xinfo) => &["CONSUMERS", "GROUPS", "HELP", "STREAM"],
            Self::Inspect(InspectCmd::Object) => {
                &["ENCODING", "FREQ", "HELP", "IDLETIME", "REFCOUNT"]
            }
            Self::Inspect(InspectCmd::MemoryOf) => {
                &["DOCTOR", "HELP", "MALLOC-STATS", "PURGE", "STATS", "USAGE"]
            }
            _ => &[],
        }
    }
}
