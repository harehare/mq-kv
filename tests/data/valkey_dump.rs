//! A dump written by Valkey 9.2.2, byte for byte, a part to each key.
//!
//! The bytes are Valkey's own: they are what shows that its dumps are read. A
//! change needs a new checksum in `END`, or eight zero bytes there, which skip
//! the check. To remake it, make the keys told of here with a Valkey and `SAVE`.

/// The magic and the version of the format.
const HEADER: &[u8] = b"VALKEY081";

/// What wrote it, and when.
const ABOUT: &[u8] = b"\xfa\x0avalkey-ver\x059.2.2\xfa\x0aredis-bits\xc0@\xfa\x05ctime\xc2\xeb\
      \x152k\xfa\x08used-mem\xc2\x80\x89\x1c\x00\xfa\x08aof-base\xc0\x00";

/// Database 0: 15 keys, of which 1 expires.
const DATABASE_0: &[u8] = b"\xfe\x00\xfb\x0f\x01";

/// `SADD sl a b`, as a listpack.
const SET_SMALL: &[u8] = b"\x14\x02sl\x0d\x0d\x00\x00\x00\x02\x00\x81a\x02\x81b\x02\xff";

/// `ZADD z 1.5 a inf b`, as a listpack.
const ZSET_SMALL: &[u8] =
    b"\x11\x01z\x17\x17\x00\x00\x00\x04\x00\x81a\x02\x831.5\x04\x81b\x02\x83in\
      f\x04\xff";

/// `ht`: field `a` is 1 and expires at 4102444800 s, field `b` is 2 and does not.
const HASH_EXPIRING: &[u8] =
    b"\x16\x02ht\x02\x01a\xc0\x01\x00\xd8\xc3,\xbb\x03\x00\x00\x01b\xc0\x02\
      \xff\xff\xff\xff\xff\xff\xff\xff";

/// `st`: entries `1-1 f v` and `3-1 g u`, and a group `g` whose consumer `alice`
/// has 2 entries pending, one of them deleted since.
const STREAM: &[u8] = b"\x15\x02st\x01\x10\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\
      \x00\x00\x01\xc328\x078\x00\x00\x00\x16\x00\x02\x01@\x00\x07\x81f\x02\
      \x00\x01\x02\x01\x00\x20\x01\x05\x81v\x02\x04\x01\x03\x20\x14\x20\x0a\
      \x00w\x20\x0a\x80\x17\x20\"\x07g\x02\x81u\x02\x06\x01\xff\x02\x03\x01\
      \x01\x01\x02\x01\x03\x01\x01g\x02\x01\x02\x02\x00\x00\x00\x00\x00\x00\
      \x00\x01\x00\x00\x00\x00\x00\x00\x00\x01J\x9e\xa5\xbb\xa2\x01\x00\x00\
      \x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\x00\x00\x00\x00\x01J\
      \x9e\xa5\xbb\xa2\x01\x00\x00\x01\x01\x05aliceJ\x9e\xa5\xbb\xa2\x01\x00\
      \x00J\x9e\xa5\xbb\xa2\x01\x00\x00\x02\x00\x00\x00\x00\x00\x00\x00\x01\
      \x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x02\x00\x00\
      \x00\x00\x00\x00\x00\x01";

/// `sbig`: members `a` and `b`, as a hash table.
const SET: &[u8] = b"\x02\x04sbig\x02\x01a\x01b";

/// `SET s hello`
const STRING: &[u8] = b"\x00\x01s\x05hello";

/// `SET n 40000`, as an integer.
const NUMBER: &[u8] = b"\x00\x01n\xc2@\x9c\x00\x00";

/// `long`: 200 bytes, compressed.
const COMPRESSED: &[u8] = b"\x00\x04long\xc3\x0a@\xc8\x02aba\xe0\xba\x01\x01ab";

/// `SET kept v`, expiring at 4102444800000 ms.
const EXPIRING: &[u8] = b"\xfc\x00\xd8\xc3,\xbb\x03\x00\x00\x00\x04kept\x01v";

/// `HSET h a 1 b two`, as a listpack.
const HASH_SMALL: &[u8] = b"\x10\x01h\x14\x14\x00\x00\x00\x04\x00\x81a\x02\x01\x01\x81b\x02\x83two\
      \x04\xff";

/// `RPUSH l a 1 -5 100000`
const LIST: &[u8] = b"\x12\x01l\x01\x02\x14\x14\x00\x00\x00\x04\x00\x81a\x02\x01\x01\xdf\xfb\
      \x02\xf2\xa0\x86\x01\x04\xff";

/// `SADD si 1 2 100000`
const INTSET: &[u8] = b"\x0b\x02si\x14\x04\x00\x00\x00\x03\x00\x00\x00\x01\x00\x00\x00\x02\x00\
      \x00\x00\xa0\x86\x01\x00";

/// `ph`: a path hash, read with `PHGET ph $.a x`.
const PATH_HASH: &[u8] = b"\x17\x02ph\x01\x03$.a\x01\x01x\xc0\x01";

/// `HSET hbig a 1`, as a hash table.
const HASH: &[u8] = b"\x04\x04hbig\x01\x01a\xc0\x01";

/// `ZADD zbig 2.5 a`, as a skiplist.
const ZSET: &[u8] = b"\x05\x04zbig\x01\x01a\x00\x00\x00\x00\x00\x00\x04@";

/// Database 3: 1 key.
const DATABASE_3: &[u8] = b"\xfe\x03\xfb\x01\x00";

/// `SET other db3`
const STRING_IN_3: &[u8] = b"\x00\x05other\x03db3";

/// The end, and the CRC64 of all before it.
const END: &[u8] = b"\xff\x125\"\xfaw\xfe\x95u";

/// The whole of it.
pub fn dump() -> Vec<u8> {
    [
        HEADER,
        ABOUT,
        DATABASE_0,
        SET_SMALL,
        ZSET_SMALL,
        HASH_EXPIRING,
        STREAM,
        SET,
        STRING,
        NUMBER,
        COMPRESSED,
        EXPIRING,
        HASH_SMALL,
        LIST,
        INTSET,
        PATH_HASH,
        HASH,
        ZSET,
        DATABASE_3,
        STRING_IN_3,
        END,
    ]
    .concat()
}
