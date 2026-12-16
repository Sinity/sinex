use super::*;
use futures::StreamExt as _;

#[devkit::test]
async fn broker_preserves_ten_mib_in_both_directions_with_binary_chunk_bodies() {
    let server = devkit::nats::test_nats().unwrap();
    let client = async_nats::connect(server.url()).await.unwrap();
    let mut received = client.subscribe("binary.fixture").await.unwrap();
    client.flush().await.unwrap();
    let expected: Vec<u8> = (0..=255).cycle().take(10 * 1024 * 1024).collect();
    for upload in [false, true] {
        let mut received_bytes = Vec::new();
        let mut published = 0;
        for (sequence, data) in expected.chunks(64 * 1024).enumerate() {
            let offset = received_bytes.len() as u64;
            let (headers, payload) = if upload {
                let frame = Ingress::Chunk {
                    descriptor: vec![0, 1, 255],
                    frame: format!("part/{offset}"),
                    for_frame: "fixture".into(),
                    blob: "object".into(),
                    offset,
                    total: expected.len() as u64,
                    data: data.to_vec(),
                };
                crate::producer::encode("fixture", &frame).unwrap()
            } else {
                let (headers, body) = crate::replies::encode(ReplyFrame::Data {
                    stream: "fixture".into(),
                    sequence: sequence as u64,
                    offset,
                    data: data.to_vec(),
                })
                .unwrap();
                (headers.unwrap(), body)
            };
            client
                .publish_with_headers("binary.fixture", headers, payload.into())
                .await
                .unwrap();
            let next = received.next().await.unwrap();
            assert_eq!(next.payload.as_ref(), data);
            let headers = next.headers.as_ref().unwrap();
            let wire = next.length - next.subject.len();
            assert_eq!(wire, size(headers) + next.payload.len());
            assert!(wire <= client.server_info().max_payload);
            published += wire;
            let payload = if upload {
                let Ingress::Chunk {
                    data,
                    offset: found,
                    ..
                } = ingress(Some(headers), &next.payload).unwrap()
                else {
                    panic!("upload chunk")
                };
                assert_eq!(found, offset);
                data
            } else {
                let ReplyFrame::Data {
                    data,
                    sequence: found,
                    ..
                } = reply(Some(headers), &next.payload).unwrap()
                else {
                    panic!("reply chunk")
                };
                assert_eq!(found, sequence as u64);
                data
            };
            received_bytes.extend(payload);
        }
        assert_eq!(received_bytes, expected);
        eprintln!("upload={upload} NATS headers plus body: {published} bytes");
    }
}

#[test]
fn a_chunk_needs_exactly_one_matching_header() {
    let data = ReplyFrame::Data {
        stream: "fixture".into(),
        sequence: 1,
        offset: 0,
        data: vec![255],
    };
    let metadata = serde_json::to_string(&data).unwrap();
    assert!(reply(None, metadata.as_bytes()).is_err());
    let mut repeated = headers(&data).unwrap();
    repeated.append(HEADER, metadata.as_str());
    assert!(reply(Some(&repeated), &[255]).is_err());
    let control = headers(&ReplyFrame::Waiting {
        stream: "fixture".into(),
    })
    .unwrap();
    assert!(reply(Some(&control), &[255]).is_err());
}

#[test]
fn an_upload_ack_identifies_both_the_chunk_range_and_bytes() {
    let identity = |offset, byte| {
        crate::producer::content_hash(&Ingress::Chunk {
            descriptor: vec![1],
            frame: "part".into(),
            for_frame: "fixture".into(),
            blob: "object".into(),
            offset,
            total: 2,
            data: vec![byte],
        })
        .unwrap()
    };
    assert_ne!(identity(0, 1), identity(0, 2));
    assert_ne!(identity(0, 1), identity(1, 1));
}
