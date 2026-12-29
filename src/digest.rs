//! Hashes, by the library that serves TLS, or by one that also builds for a
//! browser.

#[cfg(not(target_arch = "wasm32"))]
mod backend {
    use aws_lc_rs::digest;

    pub fn sha1(data: &[u8]) -> [u8; 20] {
        let mut out = [0; 20];
        out.copy_from_slice(digest::digest(&digest::SHA1_FOR_LEGACY_USE_ONLY, data).as_ref());
        out
    }

    #[derive(Clone)]
    pub struct Sha256(digest::Context);

    impl Sha256 {
        pub fn new() -> Self {
            Self(digest::Context::new(&digest::SHA256))
        }

        pub fn update(&mut self, data: &[u8]) {
            self.0.update(data);
        }

        pub fn finish(self) -> [u8; 32] {
            let mut out = [0; 32];
            out.copy_from_slice(self.0.finish().as_ref());
            out
        }
    }
}

#[cfg(target_arch = "wasm32")]
mod backend {
    use sha2::Digest as _;

    pub fn sha1(data: &[u8]) -> [u8; 20] {
        sha1::Sha1::digest(data).into()
    }

    #[derive(Clone)]
    pub struct Sha256(sha2::Sha256);

    impl Sha256 {
        pub fn new() -> Self {
            Self(sha2::Sha256::new())
        }

        pub fn update(&mut self, data: &[u8]) {
            self.0.update(data);
        }

        pub fn finish(self) -> [u8; 32] {
            self.0.finalize().into()
        }
    }
}

pub use backend::{Sha256, sha1};

/// The SHA-256 of `data` as a whole.
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(data);
    hash.finish()
}
