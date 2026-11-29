#[cfg(test)]
mod tests {
    use crate::{consts::Caps, msg::*};
    use ciborium::value::Value;

    #[test]
    fn messages_round_trip_through_cbor() {
        let hello = Hello {
            ver: 0x0100,
            dev_id: [1; 8],
            name: "desktop".into(),
            plat: Platform::Linux,
            caps: Caps::CLIP_TEXT | Caps::FILE,
            max_frame: 1_048_576,
            nonce: [2; 16],
            want: None,
        };
        assert_eq!(decode::<Hello>(&encode(&hello).unwrap()).unwrap(), hello);

        let clip = ClipPush {
            item_id: [3; 16],
            kind: ClipKind::Text,
            mime: "text/plain".into(),
            len: 5,
            sha256: [4; 32],
            inline: Some(ByteString(b"hello".to_vec())),
            ts: 42,
            preview: "hello".into(),
            req: 1,
        };
        assert_eq!(decode::<ClipPush>(&encode(&clip).unwrap()).unwrap(), clip);

        let offer = TransferOffer {
            tid: 8,
            name: "test.txt".into(),
            size: 5,
            kind: 1,
            sha256: [4; 32],
            chunk_size: 16_384,
            chunk_count: 1,
            mime: Some("text/plain".into()),
            chunk_hashes: Some(ByteString(vec![5; 32])),
            req: 2,
            item_id: None,
            mtime: None,
        };
        assert_eq!(
            decode::<TransferOffer>(&encode(&offer).unwrap()).unwrap(),
            offer
        );

        let accept = TransferAccept {
            req: 2,
            tid: 8,
            mode: 0,
            have: ByteString(vec![1]),
        };
        assert_eq!(
            decode::<TransferAccept>(&encode(&accept).unwrap()).unwrap(),
            accept
        );
        let end = TransferEnd {
            tid: 8,
            ok: true,
            blake3: [5; 32],
            req: 3,
        };
        assert_eq!(decode::<TransferEnd>(&encode(&end).unwrap()).unwrap(), end);
    }

    #[test]
    fn byte_strings_use_cbor_byte_strings() {
        let hello = Hello {
            ver: 0x0100,
            dev_id: [1; 8],
            name: "desktop".into(),
            plat: Platform::Linux,
            caps: Caps::CLIP_TEXT,
            max_frame: 1024,
            nonce: [2; 16],
            want: None,
        };
        let value: Value = ciborium::from_reader(encode(&hello).unwrap().as_slice()).unwrap();
        let Value::Map(entries) = value else {
            panic!("expected map")
        };
        assert!(
            entries
                .iter()
                .any(|(_, value)| matches!(value, Value::Bytes(bytes) if bytes == &[1; 8]))
        );
    }

    #[test]
    fn unknown_fields_are_ignored() {
        let body = vec![0xA3, 0x01, 0x01, 0x02, 0x02, 0x18, 0x63, 0x2A];
        assert_eq!(decode::<Ping>(&body).unwrap(), Ping { req: 1, ts: 2 });
    }

    #[test]
    fn invalid_enum_values_are_rejected() {
        assert!(ciborium::from_reader::<Platform, _>(&[0x00][..]).is_err());
    }
}
