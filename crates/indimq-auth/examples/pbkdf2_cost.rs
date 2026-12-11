//! Cost of one SCRAM/PBKDF2 password verification (4096 iterations).
fn main() {
    let c = indimq_auth::scram::ScramCred::new("pw", 4096);
    let t = std::time::Instant::now();
    for _ in 0..200 {
        assert!(c.verify_password(b"pw"));
    }
    println!("{{\"pbkdf2_4096_verify_ms\": {:.3}}}", t.elapsed().as_secs_f64() * 1000.0 / 200.0);
}
