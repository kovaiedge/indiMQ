//! SCRAM message parsing never panics on hostile client data.

use indimq_auth::scram::{server_final, server_first, ScramCred};

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

#[test]
fn scram_never_panics() {
    let cred = ScramCred::new("pw", 4096);
    let parts = ["n,,", "y,,", "p=x,,", "n=", "r=", "c=", "p=", ",", "=2C", "=3D", "=", "biws", "user", "abc", "m=1", "\u{0}", "é"];
    let mut r = Rng(5);
    for _ in 0..20_000 {
        let n = 1 + (r.next() % 10) as usize;
        let s: String = (0..n).map(|_| parts[(r.next() as usize) % parts.len()]).collect();
        if let Ok((_, pending)) = server_first(s.as_bytes(), |_| Some(cred.clone()), &[1; 32], 4096) {
            let t: String = (0..n).map(|_| parts[(r.next() as usize) % parts.len()]).collect();
            let _ = server_final(pending, t.as_bytes());
        }
        let _ = ScramCred::parse(&s);
    }
}
