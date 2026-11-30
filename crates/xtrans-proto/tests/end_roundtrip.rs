use xtrans_proto::msg::{self, TransferEnd};

#[test]
fn transfer_end_round_trips_for_many_digests() {
    let mut b3 = [0u8; 32];
    for seed in 0..5000u32 {
        b3[0] = seed as u8;
        b3[1] = (seed >> 8) as u8;
        b3[2] = (seed % 7) as u8;
        b3[3] = (seed % 3) as u8;
        let end = TransferEnd {
            tid: 1_700_000_000_000 + u64::from(seed),
            ok: true,
            blake3: b3,
            req: 1,
        };
        let body = msg::encode(&end).unwrap();
        let back: TransferEnd = msg::decode(&body).unwrap();
        assert_eq!(back.blake3, b3, "seed {seed}");
    }
}
