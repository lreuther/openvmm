// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The gRPC protocol of the client. Only calls with one request and one response
//! message are supported.

use super::ClientRequest;
use super::ClientWorker;
use super::Dial;
use crate::grpc::Compat;
use crate::grpc::MESSAGE;
use crate::grpc::MESSAGE_HEADER_SIZE;
use crate::grpc::STATUS;
use crate::grpc::STATUS_DETAILS;
use crate::grpc::TIMEOUT;
use crate::grpc::frame_message;
use crate::message::MAX_MESSAGE_SIZE;
use crate::rpc::status_from_err;
use crate::service::Code;
use crate::service::GenericRpc;
use crate::service::Status;
use anyhow::Context as _;
use base64::Engine as _;
use base64::engine::DecodePaddingMode;
use base64::engine::GeneralPurpose;
use base64::engine::GeneralPurposeConfig;
use futures::FutureExt;
use futures::StreamExt;
use futures_concurrency::future::Race;
use h2::RecvStream;
use h2::client::SendRequest;
use http::HeaderMap;
use mesh::CancelContext;
use mesh::Deadline;
use prost::bytes::Bytes;
use std::future::pending;
use std::time::Duration;
use thiserror::Error;
use unicycle::FuturesUnordered;

/// Why a call has no valid response.
#[derive(Debug, Error)]
enum CallError {
    #[error("http2 error")]
    H2(#[from] h2::Error),
    #[error("invalid request")]
    Request(#[from] http::Error),
    #[error("unexpected http status {0}")]
    Http(http::StatusCode),
    #[error("the response has no valid gRPC status")]
    NoStatus,
    #[error("the response has no complete message")]
    Incomplete,
    #[error("the response is compressed")]
    Compressed,
    #[error("the response has {0} bytes, which exceeds the limit")]
    TooLong(usize),
}

impl CallError {
    /// See "Mapping from HTTP/2 errors to gRPC" and "HTTP to gRPC Status Code
    /// Mapping" in the gRPC documentation.
    fn code(&self) -> Code {
        match self {
            CallError::H2(error) if error.is_reset() => match error.reason() {
                Some(h2::Reason::REFUSED_STREAM) => Code::Unavailable,
                Some(h2::Reason::CANCEL) => Code::Cancelled,
                Some(h2::Reason::ENHANCE_YOUR_CALM) => Code::ResourceExhausted,
                Some(h2::Reason::INADEQUATE_SECURITY) => Code::PermissionDenied,
                _ => Code::Internal,
            },
            CallError::H2(_) => Code::Unavailable,
            CallError::Http(status) => match status.as_u16() {
                400 => Code::Internal,
                401 => Code::Unauthenticated,
                403 => Code::PermissionDenied,
                404 => Code::Unimplemented,
                429 | 502 | 503 | 504 => Code::Unavailable,
                _ => Code::Unknown,
            },
            CallError::NoStatus => Code::Unknown,
            CallError::TooLong(_) => Code::ResourceExhausted,
            CallError::Request(_) | CallError::Incomplete | CallError::Compressed => Code::Internal,
        }
    }
}

impl<T: Dial> ClientWorker<T> {
    pub(super) async fn run_connection_grpc(&mut self, stream: T::Stream) -> anyhow::Result<()> {
        let (sender, mut connection) = h2::client::handshake(Compat(Box::pin(stream)))
            .await
            .context("failed http2 handshake")?;
        let mut calls = FuturesUnordered::new();
        let result = loop {
            while let Some(request) = self.waiting.pop_front() {
                calls.push(call(sender.clone(), request));
            }
            if self.rpc_recv.is_none() && calls.is_empty() {
                return Ok(());
            }

            enum Event {
                Request(Option<ClientRequest<GenericRpc>>),
                Completed,
                Connection(Result<(), h2::Error>),
            }

            let request = async {
                match &mut self.rpc_recv {
                    Some(recv) => Event::Request(recv.next().await),
                    None => pending().await,
                }
            };
            let completed = async {
                match calls.next().await {
                    Some(()) => Event::Completed,
                    None => pending().await,
                }
            };
            let connection = (&mut connection).map(Event::Connection);
            match (request, completed, connection).race().await {
                Event::Request(Some(request)) => self.waiting.push_back(request),
                Event::Request(None) => self.rpc_recv = None,
                Event::Completed => {}
                Event::Connection(result) => break result,
            }
        };
        // This fails all calls that did not get a response.
        drop(connection);
        while calls.next().await.is_some() {}
        result.context("fatal connection error")?;
        anyhow::bail!("the server closed the connection")
    }
}

/// Performs a call, and sends the result to its caller.
async fn call(sender: SendRequest<Bytes>, request: ClientRequest<GenericRpc>) {
    let ClientRequest {
        service,
        deadline,
        wait_ready: _,
        rpc: GenericRpc { method, data, port },
    } = request;
    let deadline = deadline.map(|deadline| *deadline);
    let mut ctx = CancelContext::new();
    if let Some(deadline) = deadline {
        ctx = ctx.with_deadline(deadline);
    }
    let result = ctx
        .until_cancelled(invoke(sender, &service, &method, &data, deadline))
        .await;
    let result = match result {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => Err(status_from_err(error.code(), error)),
        Err(_) => Err(Status {
            code: Code::DeadlineExceeded as i32,
            message: "deadline exceeded".into(),
            details: Vec::new(),
        }),
    };
    let response = mesh::OneshotSender::<mesh::OwnedMessage>::from(port);
    response.send(mesh::OwnedMessage::new(result));
}

async fn invoke(
    sender: SendRequest<Bytes>,
    service: &str,
    method: &str,
    data: &[u8],
    deadline: Option<Deadline>,
) -> Result<Result<Vec<u8>, Status>, CallError> {
    let mut sender = sender.ready().await?;
    let mut request = http::Request::post(format!("http://localhost/{service}/{method}"))
        .version(http::Version::HTTP_2)
        .header("content-type", "application/grpc+proto")
        .header("te", "trailers");
    if let Some(deadline) = deadline {
        request = request.header(TIMEOUT, format_timeout(deadline - Deadline::now()));
    }
    let (response, mut body) = sender.send_request(request.body(())?, false)?;
    body.send_data(frame_message(data).into(), true)?;

    let (head, mut body) = response.await?.into_parts();
    if head.status != http::StatusCode::OK {
        return Err(CallError::Http(head.status));
    }
    // A failed call can have its status here, and no message.
    if head.headers.contains_key(STATUS) {
        return match parse_status(&head.headers)? {
            Some(status) => Ok(Err(status)),
            None => Err(CallError::Incomplete),
        };
    }
    let message = read_message(&mut body).await?;
    let trailers = body.trailers().await?.ok_or(CallError::NoStatus)?;
    match parse_status(&trailers)? {
        Some(status) => Ok(Err(status)),
        None => Ok(Ok(message.ok_or(CallError::Incomplete)?)),
    }
}

/// Reads the only message of a response. Returns `None` if there is none.
async fn read_message(body: &mut RecvStream) -> Result<Option<Vec<u8>>, CallError> {
    let mut content = Vec::new();
    while let Some(data) = body.data().await {
        let data = data?;
        content.extend_from_slice(&data);
        if content.len() > MAX_MESSAGE_SIZE + MESSAGE_HEADER_SIZE {
            return Err(CallError::TooLong(content.len()));
        }
        body.flow_control().release_capacity(data.len())?;
    }
    if content.is_empty() {
        return Ok(None);
    }
    let (&[compressed, a, b, c, d], message) = content
        .split_first_chunk::<MESSAGE_HEADER_SIZE>()
        .ok_or(CallError::Incomplete)?;
    if compressed != 0 {
        return Err(CallError::Compressed);
    }
    if message.len() != u32::from_be_bytes([a, b, c, d]) as usize {
        return Err(CallError::Incomplete);
    }
    Ok(Some(content.split_off(MESSAGE_HEADER_SIZE)))
}

/// Returns the status of a failed call, or `None` for success.
fn parse_status(headers: &HeaderMap) -> Result<Option<Status>, CallError> {
    let text = |name| headers.get(name)?.to_str().ok();
    let code = text(STATUS)
        .and_then(|code| code.parse::<i32>().ok())
        .ok_or(CallError::NoStatus)?;
    if code == 0 {
        return Ok(None);
    }
    // Senders can omit the padding.
    const BASE64: GeneralPurpose = GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
    );
    let complete = text(STATUS_DETAILS)
        .and_then(|details| BASE64.decode(details).ok())
        .and_then(|details| <Status as prost::Message>::decode(details.as_slice()).ok())
        .filter(|status| status.code == code);
    let message = || {
        let message = text(MESSAGE).unwrap_or_default().as_bytes();
        String::from_utf8_lossy(&urlencoding::decode_binary(message)).into_owned()
    };
    Ok(Some(complete.unwrap_or_else(|| Status {
        code,
        message: message(),
        details: Vec::new(),
    })))
}

/// Returns a timeout as a number of at most 8 digits and its unit. Rounds up, so
/// that the server does not end the call before the client does.
fn format_timeout(timeout: Duration) -> String {
    const MAX: u128 = 99_999_999;
    let nanos = timeout.as_nanos().max(1);
    for (unit, size) in [
        ('n', 1),
        ('u', 1_000),
        ('m', 1_000_000),
        ('S', 1_000_000_000),
        ('M', 60_000_000_000),
    ] {
        let value = nanos.div_ceil(size);
        if value <= MAX {
            return format!("{value}{unit}");
        }
    }
    let hours = nanos.div_ceil(3_600_000_000_000);
    format!("{}H", hours.min(MAX))
}

#[cfg(test)]
mod tests {
    use super::format_timeout;
    use super::parse_status;
    use crate::Client;
    use crate::Server;
    use crate::client::ClientBuilder;
    use crate::client::ExistingConnection;
    use crate::client::UnixDialier;
    use crate::grpc::MESSAGE;
    use crate::grpc::STATUS;
    use crate::grpc::STATUS_DETAILS;
    use crate::server::RpcReceiver;
    use crate::service::Code;
    use crate::service::Status;
    use futures::StreamExt;
    use http::HeaderMap;
    use items::Example;
    use items::Method1Request;
    use items::Method1Response;
    use mesh::CancelContext;
    use pal_async::DefaultDriver;
    use pal_async::async_test;
    use pal_async::socket::PolledSocket;
    use pal_async::task::Spawn;
    use std::time::Duration;
    use test_with_tracing::test;
    use unix_socket::UnixListener;
    use unix_socket::UnixStream;

    #[expect(clippy::allow_attributes)]
    mod items {
        include!(concat!(env!("OUT_DIR"), "/ttrpc.example.v1.rs"));
    }

    type Reply = mesh::OneshotSender<Result<Method1Response, Status>>;

    /// The calls that the server received.
    struct Calls(RpcReceiver<Example>);

    impl Calls {
        async fn next(&mut self) -> (CancelContext, Method1Request, Reply) {
            match self.0.next().await.unwrap() {
                (ctx, Example::Method1(request, reply)) => (ctx, request, reply),
                _ => panic!("unexpected call"),
            }
        }
    }

    fn connect(driver: &DefaultDriver) -> (Client, Calls) {
        let (client, stream) = UnixStream::pair().unwrap();
        let mut server = Server::new();
        let calls = server.add_service::<Example>();
        let stream = PolledSocket::new(driver, stream).unwrap();
        driver
            .spawn("server", async move {
                server.serve_connection_grpc(stream).await
            })
            .detach();
        let client = PolledSocket::new(driver, client).unwrap();
        let client = Client::new_grpc(driver, ExistingConnection::new(client));
        (client, Calls(calls))
    }

    fn request(foo: impl Into<String>) -> Method1Request {
        Method1Request {
            foo: foo.into(),
            bar: String::new(),
        }
    }

    fn response(foo: impl Into<String>) -> Result<Method1Response, Status> {
        Ok(Method1Response {
            foo: foo.into(),
            bar: String::new(),
        })
    }

    #[async_test]
    async fn calls_complete_in_any_order(driver: DefaultDriver) {
        let (client, mut calls) = connect(&driver);
        // Larger than the default window of a stream.
        let long = "x".repeat(300_000);
        let first = client.call().start(Example::Method1, request(&long));
        let second = client.call().start(Example::Method1, request("b"));
        let mut replies = Vec::new();
        for _ in 0..2 {
            let (_, request, reply) = calls.next().await;
            replies.push((request.foo, reply));
        }
        replies.sort_by_key(|(foo, _)| foo.len());
        let (_, reply) = replies.remove(0);
        reply.send(response("second"));
        assert_eq!(second.await.unwrap().foo, "second");
        let (foo, reply) = replies.remove(0);
        reply.send(response(foo));
        assert_eq!(first.await.unwrap().foo, long);
        client.shutdown().await;
    }

    #[async_test]
    async fn errors_arrive_completely(driver: DefaultDriver) {
        let (client, mut calls) = connect(&driver);
        let status = Status {
            code: Code::FailedPrecondition as i32,
            message: "100% wrong:\n\"größer\"".into(),
            details: vec![prost_types::Any {
                type_url: "type.googleapis.com/test".into(),
                value: (0..=255).collect(),
            }],
        };
        let call = client.call().start(Example::Method1, request(""));
        calls.next().await.2.send(Err(status.clone()));
        assert_eq!(call.await.unwrap_err(), status);

        let call = client.call().start_raw("unknown", "method", Vec::new());
        assert_eq!(call.await.unwrap_err().code, Code::Unimplemented as i32);
    }

    /// A call that ends early must not affect the others on its connection.
    #[async_test]
    async fn deadline_ends_only_its_call(driver: DefaultDriver) {
        let (client, mut calls) = connect(&driver);
        let other = client.call().start(Example::Method1, request("other"));
        let (_ctx, _, other_reply) = calls.next().await;
        let call = client
            .call()
            .timeout(Some(Duration::from_millis(50)))
            .start(Example::Method1, request("late"));
        let (mut ctx, request, reply) = calls.next().await;
        assert_eq!(request.foo, "late");
        assert_eq!(call.await.unwrap_err().code, Code::DeadlineExceeded as i32);
        // The server knows the deadline, too.
        ctx.cancelled().await;
        reply.send(response("too late"));

        other_reply.send(response("in time"));
        assert_eq!(other.await.unwrap().foo, "in time");
        let call = client
            .call()
            .start(Example::Method1, super::tests::request("next"));
        calls.next().await.2.send(response("next"));
        assert_eq!(call.await.unwrap().foo, "next");
    }

    #[async_test]
    async fn client_connects_again(driver: DefaultDriver) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rpc.sock");
        let client = ClientBuilder::new()
            .retry_timeout(Duration::ZERO)
            .build_grpc(&driver, UnixDialier::new(driver.clone(), &path));
        for _ in 0..2 {
            let listener = UnixListener::bind(&path).unwrap();
            let mut listener = PolledSocket::new(&driver, listener).unwrap();
            let mut server = Server::new();
            let mut calls = Calls(server.add_service::<Example>());
            let connection = driver.spawn("server", {
                let driver = driver.clone();
                async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    let stream = PolledSocket::new(&driver, stream).unwrap();
                    server.serve_connection_grpc(stream).await
                }
            });
            let call = client.call().start(Example::Method1, request("a"));
            calls.next().await.2.send(response("a"));
            call.await.unwrap();

            // The server ends without an answer to this call.
            let call = client.call().start(Example::Method1, request("b"));
            let _call = calls.next().await;
            connection.cancel().await;
            assert_eq!(call.await.unwrap_err().code, Code::Unavailable as i32);
            std::fs::remove_file(&path).unwrap();
        }
    }

    #[test]
    fn status_does_not_need_details() {
        let headers = |values: &[(&'static str, &str)]| {
            values
                .iter()
                .map(|&(name, value)| (name.parse().unwrap(), value.parse().unwrap()))
                .collect::<HeaderMap>()
        };
        assert!(parse_status(&headers(&[(STATUS, "0")])).unwrap().is_none());
        parse_status(&headers(&[])).unwrap_err();
        parse_status(&headers(&[(STATUS, "x")])).unwrap_err();
        let expected = Status {
            code: 9,
            message: "a b\u{e4}".into(),
            details: Vec::new(),
        };
        // Invalid details, and details with another code, are ignored.
        for details in ["", "?", "CAE="] {
            let headers = headers(&[
                (STATUS, "9"),
                (MESSAGE, "a%20b%C3%A4"),
                (STATUS_DETAILS, details),
            ]);
            assert_eq!(parse_status(&headers).unwrap().unwrap(), expected);
        }
    }

    #[test]
    fn timeouts_have_at_most_8_digits() {
        for (timeout, expected) in [
            (Duration::ZERO, "1n"),
            (Duration::from_nanos(99_999_999), "99999999n"),
            (Duration::from_nanos(100_000_001), "100001u"),
            (Duration::from_secs(100), "100000m"),
            (Duration::from_secs(1_000_000), "1000000S"),
            (Duration::from_secs(100_000_000), "1666667M"),
            (Duration::MAX, "99999999H"),
        ] {
            assert_eq!(format_timeout(timeout), expected);
        }
    }
}
