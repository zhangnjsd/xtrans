use xtrans_proto::msg::{self, TransferEnd};

#[test]
fn transfer_end_wire_shape() {
    let end = TransferEnd {
        tid: 1,
        ok: true,
        blake3: [7; 32],
        req: 1,
    };
    let body = msg::encode(&end).unwrap();
    eprintln!("{}", hex::encode(&body));
}
