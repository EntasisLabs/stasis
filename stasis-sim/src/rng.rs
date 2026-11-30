pub fn mix(mut x: u64) -> u64 {
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51afd7ed558ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ceb9fe1a85ec53);
    x ^ (x >> 33)
}

pub fn split(root: u64, label: &str) -> u64 {
    let mut x = root ^ 0x9e3779b97f4a7c15;
    for byte in label.bytes() {
        x = mix(x ^ u64::from(byte));
    }
    x
}

pub fn hash_key(label: &str, a: u64, seed: u64) -> u64 {
    let mut x = seed ^ a.wrapping_mul(31);
    for byte in label.bytes() {
        x = mix(x ^ u64::from(byte));
    }
    x
}

#[derive(Clone)]
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = mix(self.0.wrapping_add(0x9e3779b97f4a7c15));
        self.0
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}
