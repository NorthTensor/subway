use std::{str::FromStr, time::Duration};

use super::mock::*;
use super::*;

use futures::StreamExt;
use serde_json::json;
use tokio::sync::mpsc;

#[tokio::test]
async fn basic_request() {
    let (addr, handle, mut rx, _) = dummy_server().await;

    let client = Client::with_endpoints([format!("ws://{addr}")]).unwrap();

    let task = tokio::spawn(async move {
        let req = rx.recv().await.unwrap();
        assert_eq!(req.params.to_string(), "[1]");
        req.respond(JsonValue::from_str("[1]").unwrap());
    });

    let result = client.request("mock_rpc", vec![1.into()]).await.unwrap();

    assert_eq!(result.to_string(), "[1]");

    handle.stop().unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn basic_subscription() {
    let (addr, handle, _, mut rx) = dummy_server().await;

    let client = Client::with_endpoints([format!("ws://{addr}")]).unwrap();

    let task = tokio::spawn(async move {
        let sub = rx.recv().await.unwrap();
        assert_eq!(sub.params, json!([123]));
        sub.send(json!(10)).await;
        sub.send(json!(11)).await;
        sub.send(json!(12)).await;
    });

    let result = client
        .subscribe("mock_sub", vec![123.into()], "mock_unsub")
        .await
        .unwrap();

    let result = result.map(|v| v.unwrap().to_string()).take(3).collect::<Vec<_>>().await;

    assert_eq!(result, ["10", "11", "12"]);

    handle.stop().unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn multiple_endpoints() {
    // create 3 dummy servers
    let (addr1, handle1, rx1, _) = dummy_server().await;
    let (addr2, handle2, rx2, _) = dummy_server().await;
    let (addr3, handle3, rx3, _) = dummy_server().await;

    let client = Client::with_endpoints([
        format!("ws://{addr1}"),
        format!("ws://{addr2}"),
        format!("ws://{addr3}"),
    ])
    .unwrap();

    let handle_requests = |mut rx: mpsc::Receiver<MockRequest>, n: u32| {
        tokio::spawn(async move {
            while let Some(req) = rx.recv().await {
                req.respond(JsonValue::Number(n.into()));
            }
        })
    };

    let handler1 = handle_requests(rx1, 1);
    let handler2 = handle_requests(rx2, 2);
    let handler3 = handle_requests(rx3, 3);

    let result = client.request("mock_rpc", vec![11.into()]).await.unwrap();

    assert_eq!(result.to_string(), "1");

    handle1.stop().unwrap();

    let result = client.request("mock_rpc", vec![22.into()]).await.unwrap();

    assert_eq!(result.to_string(), "2");

    client.rotate_endpoint().await;

    tokio::time::sleep(Duration::from_millis(100)).await;

    let result = client.request("mock_rpc", vec![33.into()]).await.unwrap();

    assert_eq!(result.to_string(), "3");

    handle3.stop().unwrap();

    let result = client.request("mock_rpc", vec![44.into()]).await.unwrap();

    assert_eq!(result.to_string(), "2");

    handle2.stop().unwrap();

    let (r1, r2, r3) = tokio::join!(handler1, handler2, handler3);
    r1.unwrap();
    r2.unwrap();
    r3.unwrap();
}

#[tokio::test]
async fn concurrent_requests() {
    let (addr, handle, mut rx, _) = dummy_server().await;

    let client = Client::with_endpoints([format!("ws://{addr}")]).unwrap();

    let task = tokio::spawn(async move {
        let req1 = rx.recv().await.unwrap();
        let req2 = rx.recv().await.unwrap();
        let req3 = rx.recv().await.unwrap();

        req1.respond(JsonValue::from_str("1").unwrap());
        req2.respond(JsonValue::from_str("2").unwrap());
        req3.respond(JsonValue::from_str("3").unwrap());
    });

    let res1 = client.request("mock_rpc", vec![]);
    let res2 = client.request("mock_rpc", vec![]);
    let res3 = client.request("mock_rpc", vec![]);

    let res = tokio::join!(res1, res2, res3);

    assert_eq!(res.0.unwrap().to_string(), "1");
    assert_eq!(res.1.unwrap().to_string(), "2");
    assert_eq!(res.2.unwrap().to_string(), "3");

    handle.stop().unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn retry_requests_successful() {
    let (addr1, handle1, mut rx1, _) = dummy_server().await;
    let (addr2, handle2, mut rx2, _) = dummy_server().await;

    let client = Client::new(
        [format!("ws://{addr1}"), format!("ws://{addr2}")],
        Some(Duration::from_millis(100)),
        None,
        Some(2),
    )
    .unwrap();

    let h1 = tokio::spawn(async move {
        let _req = rx1.recv().await.unwrap();
        // no response, let it timeout
        tokio::time::sleep(Duration::from_millis(200)).await;
    });

    let h2 = tokio::spawn(async move {
        let req = rx2.recv().await.unwrap();
        req.respond(json!(1));
    });

    let h3 = tokio::spawn(async move {
        let res = client.request("mock_rpc", vec![]).await.unwrap();
        assert_eq!(res.to_string(), "1");
    });

    h3.await.unwrap();
    h2.await.unwrap();
    h1.await.unwrap();

    handle1.stop().unwrap();
    handle2.stop().unwrap();
}

#[tokio::test]
async fn retry_requests_out_of_retries() {
    let (addr1, handle1, mut rx1, _) = dummy_server().await;
    let (addr2, handle2, mut rx2, _) = dummy_server().await;

    let client = Client::new(
        [format!("ws://{addr1}"), format!("ws://{addr2}")],
        Some(Duration::from_millis(100)),
        None,
        Some(2),
    )
    .unwrap();

    let h1 = tokio::spawn(async move {
        let _req = rx1.recv().await.unwrap();
        // no response, let it timeout
        tokio::time::sleep(Duration::from_millis(200)).await;
    });

    let h2 = tokio::spawn(async move {
        let _req = rx2.recv().await.unwrap();
        // no response, let it timeout
        tokio::time::sleep(Duration::from_millis(200)).await;
    });

    let h3 = tokio::spawn(async move {
        let res = client.request("mock_rpc", vec![]).await;
        assert_eq!(res.unwrap_err().data().unwrap().to_string(), "\"Request timeout\"");
    });

    h3.await.unwrap();
    h1.await.unwrap();
    h2.await.unwrap();

    handle1.stop().unwrap();
    handle2.stop().unwrap();
}

#[tokio::test]
async fn retries_one_never_retries_on_timeout() {
    let (addr1, handle1, mut rx1, _) = dummy_server().await;
    let (addr2, handle2, mut rx2, _) = dummy_server().await;

    let client = Client::with_options(
        [format!("ws://{addr1}"), format!("ws://{addr2}")],
        ClientOptions {
            request_timeout: Some(Duration::from_millis(100)),
            retries: Some(1),
            ..Default::default()
        },
    )
    .unwrap();

    let h1 = tokio::spawn(async move {
        let _req = rx1.recv().await.unwrap();
        // no response, let it timeout
        tokio::time::sleep(Duration::from_millis(300)).await;
    });

    let res = client.request("mock_rpc", vec![]).await;
    assert_eq!(res.unwrap_err().data().unwrap().to_string(), "\"Request timeout\"");

    // the call was not re-sent to the second endpoint
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        rx2.try_recv().is_err(),
        "a timed-out call was retried on another endpoint"
    );

    h1.await.unwrap();
    handle1.stop().unwrap();
    handle2.stop().unwrap();
}

// a node that takes calls and can lose its sockets with calls unanswered
struct FakeNode {
    addr: std::net::SocketAddr,
    calls: mpsc::Receiver<MockRequest>,
    watches: mpsc::Receiver<MockSubscription>,
    proxy: tokio::task::JoinHandle<()>,
    _server: jsonrpsee::server::ServerHandle,
}

impl FakeNode {
    async fn new() -> Self {
        let mut builder = TestServerBuilder::new();
        let calls = builder.register_method("author_submitExtrinsic");
        let watches = builder.register_subscription(
            "author_submitAndWatchExtrinsic",
            "author_extrinsicUpdate",
            "author_unwatchExtrinsic",
        );
        let (server_addr, server) = builder.build().await;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // the sockets live in this task's set, so aborting it closes them all
        let proxy = tokio::spawn(async move {
            let mut sockets = tokio::task::JoinSet::new();
            loop {
                let (mut from, _) = listener.accept().await.unwrap();
                sockets.spawn(async move {
                    let mut to = tokio::net::TcpStream::connect(("127.0.0.1", server_addr.port()))
                        .await
                        .unwrap();
                    let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
                });
            }
        });

        Self {
            addr,
            calls,
            watches,
            proxy,
            _server: server,
        }
    }

    fn url(&self) -> String {
        format!("ws://{}", self.addr)
    }

    fn lose_sockets(&self) {
        self.proxy.abort();
    }
}

fn two_node_client(node1: &FakeNode, node2: &FakeNode, request_timeout: Duration) -> Client {
    Client::with_options(
        [node1.url(), node2.url()],
        ClientOptions {
            request_timeout: Some(request_timeout),
            retries: Some(3),
            ..Default::default()
        },
    )
    .unwrap()
}

// long enough for the client to reach the second node and re-send
const RESEND_WINDOW: Duration = Duration::from_millis(1500);

#[test]
fn submissions_are_recognised() {
    // written out, so that a name missing from the list is noticed
    let expected = [
        "author_submitExtrinsic",
        "author_submitAndWatchExtrinsic",
        "transactionWatch_v1_submitAndWatch",
        "transaction_v1_broadcast",
        "eth_sendRawTransaction",
    ];
    assert_eq!(SUBMISSIONS.len(), expected.len());
    for method in expected {
        let (response, _rx) = tokio::sync::oneshot::channel();
        let message = Message::Request {
            method: method.into(),
            params: vec![],
            response,
            retries: 3,
        };
        assert!(message.is_submission(), "{method}");
    }
    let (response, _rx) = tokio::sync::oneshot::channel();
    let read = Message::Request {
        method: "author_pendingExtrinsics".into(),
        params: vec![],
        response,
        retries: 3,
    };
    assert!(!read.is_submission());
}

#[tokio::test]
async fn submission_is_not_sent_again_after_a_lost_socket() {
    let (mut node1, mut node2) = (FakeNode::new().await, FakeNode::new().await);
    let client = two_node_client(&node1, &node2, Duration::from_secs(10));

    let take_and_drop = async {
        let call = node1.calls.recv().await.unwrap();
        node1.lose_sockets();
        call
    };
    let (res, _call) = tokio::join!(
        client.request("author_submitExtrinsic", vec!["0x00".into()]),
        take_and_drop
    );

    // unknown outcome, never a node's refusal
    assert_eq!(res.unwrap_err().code(), jsonrpsee::types::error::INTERNAL_ERROR_CODE);
    tokio::time::sleep(RESEND_WINDOW).await;
    assert!(node2.calls.try_recv().is_err(), "the submission reached a second node");
}

#[tokio::test]
async fn watched_submission_is_not_sent_again_after_a_timeout_or_a_lost_socket() {
    for lose_socket in [false, true] {
        let mut node2 = FakeNode::new().await;
        let (taken_tx, mut taken) = mpsc::channel::<()>(1);
        let mut module = jsonrpsee::server::RpcModule::new(());
        module
            .register_subscription(
                "author_submitAndWatchExtrinsic",
                "author_extrinsicUpdate",
                "author_unwatchExtrinsic",
                move |_, pending, _, _| {
                    let taken = taken_tx.clone();
                    async move {
                        taken.send(()).await.unwrap();
                        tokio::time::sleep(Duration::from_secs(60)).await;
                        drop(pending);
                        Ok(())
                    }
                },
            )
            .unwrap();
        let server = jsonrpsee::server::ServerBuilder::default()
            .build("127.0.0.1:0")
            .await
            .unwrap();
        let server_addr = server.local_addr().unwrap();
        let _server = server.start(module);
        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let proxy = tokio::spawn(async move {
            let (mut from, _) = proxy_listener.accept().await.unwrap();
            let mut to = tokio::net::TcpStream::connect(server_addr).await.unwrap();
            let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
        });

        let timeout = if lose_socket { 10_000 } else { 300 };
        let client = Client::with_options(
            [format!("ws://{proxy_addr}"), node2.url()],
            ClientOptions {
                request_timeout: Some(Duration::from_millis(timeout)),
                retries: Some(3),
                ..Default::default()
            },
        )
        .unwrap();

        let take = async {
            taken.recv().await.unwrap();
            if lose_socket {
                proxy.abort();
            }
        };
        let (res, _) = tokio::join!(
            client.subscribe(
                "author_submitAndWatchExtrinsic",
                vec!["0x00".into()],
                "author_unwatchExtrinsic"
            ),
            take
        );

        assert!(matches!(res, Err(Error::RequestTimeout)));
        tokio::time::sleep(RESEND_WINDOW).await;
        assert!(
            node2.watches.try_recv().is_err(),
            "the submission reached a second node"
        );
    }
}

#[tokio::test]
async fn submission_waits_for_the_next_socket_when_the_current_one_is_gone() {
    let (node1, mut node2) = (FakeNode::new().await, FakeNode::new().await);
    let client = two_node_client(&node1, &node2, Duration::from_secs(10));
    // connected to node 1
    tokio::time::sleep(Duration::from_millis(300)).await;
    node1.lose_sockets();

    let answer = async {
        let call = node2.calls.recv().await.unwrap();
        call.respond("0xhash".into());
    };
    // nothing was sent to node 1, so the one attempt goes to node 2; a call
    // written in the instant before the client notices may end unknown
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (res, _) = tokio::join!(client.request("author_submitExtrinsic", vec!["0x00".into()]), answer);
    assert_eq!(res.unwrap(), JsonValue::from("0xhash"));
    assert!(node2.calls.try_recv().is_err(), "sent more than once");
}

#[tokio::test]
async fn a_refused_submission_keeps_the_nodes_answer() {
    let mut builder = TestServerBuilder::new();
    builder.register_error_subscription(
        "author_submitAndWatchExtrinsic",
        "author_extrinsicUpdate",
        "author_unwatchExtrinsic",
    );
    let (addr1, _server1) = builder.build().await;
    let mut node2 = FakeNode::new().await;
    let client = Client::with_endpoints([format!("ws://{addr1}"), node2.url()]).unwrap();

    let res = client
        .subscribe(
            "author_submitAndWatchExtrinsic",
            vec!["0x00".into()],
            "author_unwatchExtrinsic",
        )
        .await;
    match res {
        Err(Error::Call(err)) => assert_eq!((err.code(), err.message()), (1010, "Invalid Transaction")),
        other => panic!("expected the node's refusal, got {other:?}"),
    }
    tokio::time::sleep(RESEND_WINDOW).await;
    assert!(
        node2.watches.try_recv().is_err(),
        "a refused submission went to a second node"
    );
}

#[tokio::test]
async fn submission_goes_to_the_node_that_accepts_a_connection() {
    // nothing listens on the first endpoint, so nothing can be written to it
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_addr = closed.local_addr().unwrap();
    drop(closed);
    let mut node2 = FakeNode::new().await;
    let client = Client::with_endpoints([format!("ws://{closed_addr}"), node2.url()]).unwrap();

    let answer = async { node2.calls.recv().await.unwrap().respond("0xhash".into()) };
    let (res, _) = tokio::join!(client.request("author_submitExtrinsic", vec!["0x00".into()]), answer);
    assert_eq!(res.unwrap(), JsonValue::from("0xhash"));
}

// an address nothing listens on yet
async fn closed_addr() -> std::net::SocketAddr {
    tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap()
}

// a node that comes up at `addr`, for calls of both forms
async fn node_at(addr: std::net::SocketAddr) -> (jsonrpsee::server::ServerHandle, mpsc::Receiver<String>) {
    let (seen_tx, seen) = mpsc::channel::<String>(16);
    let mut module = jsonrpsee::server::RpcModule::new(());
    for method in ["author_submitExtrinsic", "mock_rpc"] {
        let seen = seen_tx.clone();
        module
            .register_async_method(method, move |_, _, _| {
                let seen = seen.clone();
                async move {
                    seen.send(method.into()).await.unwrap();
                    "0xhash"
                }
            })
            .unwrap();
    }
    module
        .register_subscription(
            "author_submitAndWatchExtrinsic",
            "author_extrinsicUpdate",
            "author_unwatchExtrinsic",
            move |_, pending, _, _| {
                let seen = seen_tx.clone();
                async move {
                    seen.send("author_submitAndWatchExtrinsic".into()).await.unwrap();
                    let _sink = pending.accept().await?;
                    Ok(())
                }
            },
        )
        .unwrap();
    let server = jsonrpsee::server::ServerBuilder::default().build(addr).await.unwrap();
    (server.start(module), seen)
}

// longer than any wait between two connection attempts in these tests
const RECONNECT_WINDOW: Duration = Duration::from_secs(8);

#[tokio::test]
async fn submission_is_not_written_once_its_time_is_up() {
    let addr = closed_addr().await;
    let client = Client::with_options(
        [format!("ws://{addr}")],
        ClientOptions {
            request_timeout: Some(Duration::from_millis(700)),
            ..Default::default()
        },
    )
    .unwrap();

    let started = std::time::Instant::now();
    let (submit, watch) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            client.request("author_submitExtrinsic", vec!["0x00".into()]),
            client.subscribe(
                "author_submitAndWatchExtrinsic",
                vec!["0x00".into()],
                "author_unwatchExtrinsic"
            )
        )
    })
    .await
    .expect("the submissions got no answer");
    let waited = started.elapsed();
    assert_eq!(submit.unwrap_err().code(), jsonrpsee::types::error::INTERNAL_ERROR_CODE);
    assert!(matches!(watch, Err(Error::RequestTimeout)));
    assert!(
        waited >= Duration::from_millis(700) && waited < Duration::from_millis(1500),
        "answered after {waited:?}"
    );

    let (_server, mut seen) = node_at(addr).await;
    // a call taken now is served, so the queue has been worked through
    let read = tokio::time::timeout(RECONNECT_WINDOW, client.request("mock_rpc", vec![])).await;
    assert_eq!(read.unwrap().unwrap(), JsonValue::from("0xhash"));
    tokio::time::sleep(RESEND_WINDOW).await;
    assert_eq!(seen.recv().await.unwrap(), "mock_rpc");
    assert!(seen.try_recv().is_err(), "a late submission was written");
}

#[tokio::test]
async fn submission_is_not_written_when_nobody_waits_for_it() {
    let addr = closed_addr().await;
    let client = Client::with_endpoints([format!("ws://{addr}")]).unwrap();

    // both callers leave long before the 30 s limit
    let left = tokio::time::timeout(Duration::from_millis(300), async {
        tokio::join!(
            client.request("author_submitExtrinsic", vec!["0x00".into()]),
            client.subscribe(
                "author_submitAndWatchExtrinsic",
                vec!["0x00".into()],
                "author_unwatchExtrinsic"
            )
        )
    })
    .await;
    assert!(left.is_err());

    let (_server, mut seen) = node_at(addr).await;
    let read = tokio::time::timeout(RECONNECT_WINDOW, client.request("mock_rpc", vec![])).await;
    assert_eq!(read.unwrap().unwrap(), JsonValue::from("0xhash"));
    tokio::time::sleep(RESEND_WINDOW).await;
    assert_eq!(seen.recv().await.unwrap(), "mock_rpc");
    assert!(seen.try_recv().is_err(), "an abandoned submission was written");
}

#[tokio::test]
async fn submission_that_waited_within_its_time_is_written_once() {
    let addr = closed_addr().await;
    let client = Client::with_endpoints([format!("ws://{addr}")]).unwrap();
    let node = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        node_at(addr).await
    };
    let (res, (_server, mut seen)) = tokio::join!(client.request("author_submitExtrinsic", vec!["0x00".into()]), node);
    assert_eq!(res.unwrap(), JsonValue::from("0xhash"));
    tokio::time::sleep(RESEND_WINDOW).await;
    assert_eq!(seen.recv().await.unwrap(), "author_submitExtrinsic");
    assert!(seen.try_recv().is_err(), "sent more than once");
}

#[tokio::test]
async fn a_read_keeps_its_three_attempts() {
    let (addr, handle, mut rx, _) = dummy_server().await;
    let client = Client::with_options(
        [format!("ws://{addr}")],
        ClientOptions {
            request_timeout: Some(Duration::from_millis(200)),
            ..Default::default()
        },
    )
    .unwrap();

    let mut unanswered = vec![];
    let attempts = async {
        for _ in 0..3 {
            unanswered.push(rx.recv().await.unwrap());
        }
    };
    let (res, _) = tokio::join!(client.request("mock_rpc", vec![]), attempts);
    assert!(res.is_err());
    assert!(rx.try_recv().is_err(), "more than three attempts");
    handle.stop().unwrap();
}

// a dummy server that also answers system_health with `health`
async fn health_server(
    health: JsonValue,
) -> (
    std::net::SocketAddr,
    jsonrpsee::server::ServerHandle,
    mpsc::Receiver<MockRequest>,
) {
    let mut builder = TestServerBuilder::new();
    let rx = builder.register_method("mock_rpc");
    let mut health_rx = builder.register_method("system_health");
    let (addr, handle) = builder.build().await;
    tokio::spawn(async move {
        while let Some(req) = health_rx.recv().await {
            req.respond(health.clone());
        }
    });
    (addr, handle, rx)
}

fn healthy() -> JsonValue {
    json!({"peers": 40, "isSyncing": false, "shouldHavePeers": true})
}

#[tokio::test]
async fn failback_returns_to_first_endpoint() {
    let (addr1, handle1, rx1) = health_server(healthy()).await;
    let (addr2, handle2, rx2) = health_server(healthy()).await;
    let (addr3, handle3, rx3) = health_server(healthy()).await;

    let client = Client::with_options(
        [
            format!("ws://{addr1}"),
            format!("ws://{addr2}"),
            format!("ws://{addr3}"),
        ],
        ClientOptions {
            failback_interval: Some(Duration::from_millis(300)),
            ..Default::default()
        },
    )
    .unwrap();

    let handle_requests = |mut rx: mpsc::Receiver<MockRequest>, n: u32| {
        tokio::spawn(async move {
            while let Some(req) = rx.recv().await {
                req.respond(JsonValue::Number(n.into()));
            }
        })
    };
    let handler1 = handle_requests(rx1, 1);
    let handler2 = handle_requests(rx2, 2);
    let handler3 = handle_requests(rx3, 3);

    assert_eq!(client.request("mock_rpc", vec![]).await.unwrap().to_string(), "1");

    client.rotate_endpoint().await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(client.request("mock_rpc", vec![]).await.unwrap().to_string(), "2");

    // the first endpoint is healthy, so the first probe (300 ms after start)
    // moves the client straight back to it, not on to the third as a plain
    // round-robin reconnect would; the next probe is not due until 600 ms
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(client.request("mock_rpc", vec![]).await.unwrap().to_string(), "1");

    drop(client);
    handle1.stop().unwrap();
    handle2.stop().unwrap();
    handle3.stop().unwrap();
    let _ = tokio::join!(handler1, handler2, handler3);
}

// the first endpoint accepts connections but is not serving: the client stays
// where it is, where a plain connection check would have failed back
async fn assert_no_failback_to(first_health: JsonValue) {
    let (addr1, handle1, rx1) = health_server(first_health).await;
    let (addr2, handle2, rx2) = health_server(healthy()).await;
    let (addr3, handle3, rx3) = health_server(healthy()).await;

    let client = Client::with_options(
        [
            format!("ws://{addr1}"),
            format!("ws://{addr2}"),
            format!("ws://{addr3}"),
        ],
        ClientOptions {
            failback_interval: Some(Duration::from_millis(300)),
            ..Default::default()
        },
    )
    .unwrap();

    let handle_requests = |mut rx: mpsc::Receiver<MockRequest>, n: u32| {
        tokio::spawn(async move {
            while let Some(req) = rx.recv().await {
                req.respond(JsonValue::Number(n.into()));
            }
        })
    };
    let handler1 = handle_requests(rx1, 1);
    let handler2 = handle_requests(rx2, 2);
    let handler3 = handle_requests(rx3, 3);

    assert_eq!(client.request("mock_rpc", vec![]).await.unwrap().to_string(), "1");

    client.rotate_endpoint().await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(client.request("mock_rpc", vec![]).await.unwrap().to_string(), "2");

    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(client.request("mock_rpc", vec![]).await.unwrap().to_string(), "2");

    drop(client);
    handle1.stop().unwrap();
    handle2.stop().unwrap();
    handle3.stop().unwrap();
    let _ = tokio::join!(handler1, handler2, handler3);
}

#[tokio::test]
async fn no_failback_to_syncing_endpoint() {
    assert_no_failback_to(json!({"peers": 40, "isSyncing": true, "shouldHavePeers": true})).await;
}

#[tokio::test]
async fn no_failback_to_endpoint_without_peers() {
    assert_no_failback_to(json!({"peers": 0, "isSyncing": false, "shouldHavePeers": true})).await;
}

#[tokio::test]
async fn no_failback_without_system_health() {
    let (addr1, handle1, rx1, _) = dummy_server().await;
    let (addr2, handle2, rx2) = health_server(healthy()).await;
    let (addr3, handle3, rx3) = health_server(healthy()).await;

    let client = Client::with_options(
        [
            format!("ws://{addr1}"),
            format!("ws://{addr2}"),
            format!("ws://{addr3}"),
        ],
        ClientOptions {
            failback_interval: Some(Duration::from_millis(300)),
            ..Default::default()
        },
    )
    .unwrap();

    let handle_requests = |mut rx: mpsc::Receiver<MockRequest>, n: u32| {
        tokio::spawn(async move {
            while let Some(req) = rx.recv().await {
                req.respond(JsonValue::Number(n.into()));
            }
        })
    };
    let handler1 = handle_requests(rx1, 1);
    let handler2 = handle_requests(rx2, 2);
    let handler3 = handle_requests(rx3, 3);

    client.rotate_endpoint().await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(client.request("mock_rpc", vec![]).await.unwrap().to_string(), "2");
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(client.request("mock_rpc", vec![]).await.unwrap().to_string(), "2");

    drop(client);
    handle1.stop().unwrap();
    handle2.stop().unwrap();
    handle3.stop().unwrap();
    let _ = tokio::join!(handler1, handler2, handler3);
}

// the client is on an endpoint that answers but is not serving; it moves on
// once that has lasted `unready_rotate_after`, if the next endpoint is ready
async fn endpoint_after_unready(first_health: JsonValue, second_health: JsonValue) -> String {
    let (addr1, handle1, rx1) = health_server(first_health).await;
    let (addr2, handle2, rx2) = health_server(second_health).await;
    let (addr3, handle3, rx3) = health_server(healthy()).await;

    let client = Client::with_options(
        [
            format!("ws://{addr1}"),
            format!("ws://{addr2}"),
            format!("ws://{addr3}"),
        ],
        ClientOptions {
            unready_rotate_after: Some(Duration::from_millis(300)),
            ..Default::default()
        },
    )
    .unwrap();

    let handle_requests = |mut rx: mpsc::Receiver<MockRequest>, n: u32| {
        tokio::spawn(async move {
            while let Some(req) = rx.recv().await {
                req.respond(JsonValue::Number(n.into()));
            }
        })
    };
    let handler1 = handle_requests(rx1, 1);
    let handler2 = handle_requests(rx2, 2);
    let handler3 = handle_requests(rx3, 3);

    assert_eq!(client.request("mock_rpc", vec![]).await.unwrap().to_string(), "1");

    // probes every 100 ms: first seen not ready at ~100 ms, rotation due at ~400 ms
    tokio::time::sleep(Duration::from_millis(800)).await;
    let endpoint = client.request("mock_rpc", vec![]).await.unwrap().to_string();

    drop(client);
    handle1.stop().unwrap();
    handle2.stop().unwrap();
    handle3.stop().unwrap();
    let _ = tokio::join!(handler1, handler2, handler3);
    endpoint
}

fn syncing() -> JsonValue {
    json!({"peers": 40, "isSyncing": true, "shouldHavePeers": true})
}

#[tokio::test]
async fn rotates_off_syncing_endpoint() {
    assert_eq!(endpoint_after_unready(syncing(), healthy()).await, "2");
}

#[tokio::test]
async fn rotates_off_endpoint_without_peers() {
    let no_peers = json!({"peers": 0, "isSyncing": false, "shouldHavePeers": true});
    assert_eq!(endpoint_after_unready(no_peers, healthy()).await, "2");
}

#[tokio::test]
async fn stays_on_ready_endpoint() {
    assert_eq!(endpoint_after_unready(healthy(), healthy()).await, "1");
}

#[tokio::test]
async fn stays_when_next_endpoint_is_not_ready_either() {
    assert_eq!(endpoint_after_unready(syncing(), syncing()).await, "1");
}

#[tokio::test]
async fn no_failback_without_interval() {
    let (addr1, handle1, rx1, _) = dummy_server().await;
    let (addr2, handle2, rx2, _) = dummy_server().await;

    let client = Client::with_endpoints([format!("ws://{addr1}"), format!("ws://{addr2}")]).unwrap();

    let handle_requests = |mut rx: mpsc::Receiver<MockRequest>, n: u32| {
        tokio::spawn(async move {
            while let Some(req) = rx.recv().await {
                req.respond(JsonValue::Number(n.into()));
            }
        })
    };
    let handler1 = handle_requests(rx1, 1);
    let handler2 = handle_requests(rx2, 2);

    client.rotate_endpoint().await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(client.request("mock_rpc", vec![]).await.unwrap().to_string(), "2");

    drop(client);
    handle1.stop().unwrap();
    handle2.stop().unwrap();
    let _ = tokio::join!(handler1, handler2);
}

#[test]
fn config_parses_timeout_retries_failback() {
    let config: ClientConfig = serde_yaml::from_str(
        "endpoints: [ws://127.0.0.1:1]\nshuffle_endpoints: false\nrequest_timeout_seconds: 28\nretries: 1\nfailback_interval_seconds: 30\nunready_rotate_seconds: 60\n",
    )
    .unwrap();
    let options = config.options();
    assert_eq!(options.request_timeout, Some(Duration::from_secs(28)));
    assert_eq!(options.retries, Some(1));
    assert_eq!(options.failback_interval, Some(Duration::from_secs(30)));
    assert_eq!(options.unready_rotate_after, Some(Duration::from_secs(60)));

    let defaults: ClientConfig = serde_yaml::from_str("endpoints: [ws://127.0.0.1:1]\n").unwrap();
    let options = defaults.options();
    assert_eq!(
        (options.request_timeout, options.retries, options.failback_interval),
        (None, None, None)
    );
    assert_eq!(options.unready_rotate_after, None);
}
