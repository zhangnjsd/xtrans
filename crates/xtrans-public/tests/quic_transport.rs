use xtrans_public::{QuicConfig, QuicConnection, QuicListener};

#[tokio::test]
async fn pinned_control_and_data_streams() {
    let server = QuicConfig::self_signed("xtrans").unwrap();
    let pin = server.peer_spki_sha256();
    let listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), &server).unwrap();
    let address = listener.local_addr().unwrap();
    let client = QuicConfig::self_signed("xtrans")
        .unwrap()
        .pin_peer_spki(pin);
    let handle = tokio::spawn(async move {
        let connection = listener.accept().await.unwrap().unwrap();
        let mut control = connection.accept_control().await.unwrap();
        assert_eq!(control.recv_frame().await.unwrap(), br#"{"type":"offer"}"#);
        control.send_frame(b"accepted").await.unwrap();
        let mut data = connection.accept_data().await.unwrap();
        let bytes = data.read_to_end(4096).await.unwrap();
        assert_eq!(bytes, b"payload");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    });
    let connection = QuicConnection::connect(address, &client).await.unwrap();
    let mut control = connection.open_control().await.unwrap();
    control.send_frame(br#"{"type":"offer"}"#).await.unwrap();
    assert_eq!(control.recv_frame().await.unwrap(), b"accepted");
    let mut data = connection.open_data().await.unwrap();
    data.write_all(b"payload").await.unwrap();
    data.finish().unwrap();
    handle.await.unwrap();
    connection.close();
}

#[tokio::test]
async fn wrong_certificate_pin_is_rejected() {
    let server = QuicConfig::self_signed("xtrans").unwrap();
    let listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), &server).unwrap();
    let address = listener.local_addr().unwrap();
    let client = QuicConfig::self_signed("xtrans")
        .unwrap()
        .pin_peer_spki([7; 32]);
    let accepted = tokio::spawn(async move { listener.accept().await });
    assert!(QuicConnection::connect(address, &client).await.is_err());
    accepted.abort();
}
