use super::*;

#[devkit::test]
fn endpoints() {
    assert!(matches!(
        Endpoint::parse("unix:/run/sinex/s.sock").unwrap(),
        Endpoint::Unix(_)
    ));
    assert!(matches!(
        Endpoint::parse("/run/sinex/s.sock").unwrap(),
        Endpoint::Unix(_)
    ));
    assert!(
        matches!(Endpoint::parse("http://127.0.0.1:7171/").unwrap(), Endpoint::Tcp(h) if h == "127.0.0.1:7171")
    );
    assert!(Endpoint::parse("relative").is_err());
    assert_eq!(percent_encode("a b&c"), "a%20b%26c");
}

#[devkit::test]
async fn dropping_an_unbounded_call_closes_its_http_driver() {
    use tokio::io::AsyncReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (received, waiting) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut bytes = Vec::new();
        loop {
            let mut chunk = [0; 1024];
            let count = stream.read(&mut chunk).await.unwrap();
            assert!(count > 0);
            bytes.extend_from_slice(&chunk[..count]);
            if let Some(at) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
                let headers = std::str::from_utf8(&bytes[..at]).unwrap();
                let length: usize = headers
                    .lines()
                    .find_map(|line| {
                        line.split_once(':')
                            .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                            .map(|(_, value)| value.trim().parse().unwrap())
                    })
                    .unwrap();
                if bytes.len() >= at + 4 + length {
                    break;
                }
            }
        }
        received.send(()).unwrap();
        let mut byte = [0];
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(2), stream.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0,
            "cancelled call kept its HTTP socket alive"
        );
    });
    let client = Client {
        endpoint: Endpoint::Tcp(address.to_string()),
        token: "synthetic".into(),
        deadline: command_surface::Deadline::None,
    };
    let call = tokio::spawn(async move {
        let mut request = command_surface::RunnableRequest::new(
            "status",
            serde_json::json!({}),
            "cancelled-read",
        );
        request.deadline = command_surface::Deadline::None;
        client.surface::<serde_json::Value>(&request).await
    });
    waiting.await.unwrap();
    call.abort();
    assert!(matches!(call.await, Err(e) if e.is_cancelled()));
    server.await.unwrap();
}

#[tokio::test]
async fn backup_keeps_a_stop_event_buffered_with_the_snapshot() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = Vec::new();
        while !bytes.windows(4).any(|window| window == b"\r\n\r\n") {
            let mut buffer = [0; 1024];
            let count = socket.read(&mut buffer).await.unwrap();
            assert!(count > 0);
            bytes.extend_from_slice(&buffer[..count]);
        }
        let failure =
            serde_json::to_string(&Failure::new(FailureKind::Cancelled, "synthetic shutdown"))
                .unwrap();
        let body = format!("event: snapshot\ndata: {{}}\n\nevent: error\ndata: {failure}\n\n");
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    });
    let client = Client {
        endpoint: Endpoint::Tcp(address.to_string()),
        token: "synthetic".into(),
        deadline: command_surface::Deadline::None,
    };
    let (job, mut stream) = client.backup_start("/synthetic-output").await.unwrap();
    assert_eq!(job, "{}");
    assert!(
        stream
            .stopped()
            .await
            .to_string()
            .contains("synthetic shutdown")
    );
    server.await.unwrap();
}

#[tokio::test]
async fn follow_sends_position_and_propagates_a_terminal_error() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
        }
        let request = String::from_utf8(request).unwrap().to_lowercase();
        assert!(request.contains("last-event-id: 4\r\n"), "{request}");
        assert!(request.contains("until_idle=true"));
        let failure =
            serde_json::to_string(&Failure::new(FailureKind::Cancelled, "incomplete read"))
                .unwrap();
        let body =
            format!("id: 5\ndata: {{\"text\":\"café\"}}\n\nevent: error\ndata: {failure}\n\n");
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    });
    let client = Client {
        endpoint: Endpoint::Tcp(address.to_string()),
        token: "synthetic".into(),
        deadline: command_surface::Deadline::None,
    };
    let mut rows = Vec::new();
    let result = client
        .follow(
            "events",
            FollowOptions {
                after: Some(4),
                until_idle: true,
            },
            |_, position, row| rows.push((position, row)),
        )
        .await;
    assert_eq!(rows, vec![(5, serde_json::json!({"text":"café"}))]);
    assert!(result.unwrap_err().to_string().contains("incomplete read"));
    server.await.unwrap();
}
