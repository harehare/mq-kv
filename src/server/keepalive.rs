//! TCP keepalive, so that a connection whose other end is gone without a word,
//! as after a power cut, does not stay for ever.

use std::io;
use std::time::Duration;

use mio::net::TcpStream;

/// Probes `socket` once it has been quiet for `idle`, and closes it if nothing
/// comes back to 3 probes a third of that apart, as Valkey does.
#[cfg(unix)]
pub(super) fn keep_alive(socket: &TcpStream, idle: Duration) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    #[cfg(target_os = "macos")]
    const IDLE: libc::c_int = libc::TCP_KEEPALIVE;
    #[cfg(not(target_os = "macos"))]
    const IDLE: libc::c_int = libc::TCP_KEEPIDLE;

    // The longest that Linux takes.
    let idle = libc::c_int::try_from(idle.as_secs()).map_or(32_767, |s| s.min(32_767));
    let fd = socket.as_raw_fd();
    set(fd, libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1)?;
    set(fd, libc::IPPROTO_TCP, IDLE, idle)?;
    set(
        fd,
        libc::IPPROTO_TCP,
        libc::TCP_KEEPINTVL,
        (idle / 3).max(1),
    )?;
    set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPCNT, 3)
}

#[cfg(not(unix))]
pub(super) fn keep_alive(_: &TcpStream, _: Duration) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
#[allow(unsafe_code)]
fn set(
    fd: libc::c_int,
    level: libc::c_int,
    name: libc::c_int,
    value: libc::c_int,
) -> io::Result<()> {
    let size = size_of_val(&value) as libc::socklen_t;
    // SAFETY: `value` is read for `size` bytes, which is its size.
    let status = unsafe { libc::setsockopt(fd, level, name, (&raw const value).cast(), size) };

    match status {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::fd::AsRawFd;

    #[allow(unsafe_code)]
    fn get(fd: libc::c_int, level: libc::c_int, name: libc::c_int) -> libc::c_int {
        let mut value: libc::c_int = 0;
        let mut size = size_of_val(&value) as libc::socklen_t;
        // SAFETY: `value` may be written for `size` bytes, which is its size.
        let status =
            unsafe { libc::getsockopt(fd, level, name, (&raw mut value).cast(), &mut size) };
        assert_eq!(status, 0);
        value
    }

    #[test]
    fn the_system_takes_what_is_asked() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        keep_alive(&socket, Duration::from_secs(300)).unwrap();
        let fd = socket.as_raw_fd();
        assert_ne!(get(fd, libc::SOL_SOCKET, libc::SO_KEEPALIVE), 0);
        assert_eq!(get(fd, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL), 100);
        assert_eq!(get(fd, libc::IPPROTO_TCP, libc::TCP_KEEPCNT), 3);
    }
}
