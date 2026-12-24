//! The checks a connection and each of its requests pass before a request
//! is served.
//!
//! This server answers only to this machine. [`answers`] is checked on each
//! connection, by the address of its peer, which no request can write. The
//! handler closes a connection from any other machine before it reads a
//! request.
//!
//! A page on any site a browser on this machine has open can still send
//! requests to `localhost:7855`. One that makes its own name resolve to
//! `127.0.0.1`, a DNS rebinding, can read the answers too. So [`guard`]
//! checks each request. It must name this machine as its `Host`. A request
//! that carries an `Origin`, as a browser's WebSocket upgrade and its
//! requests other than GET do, must come from this server's own origin.
//! A request without one comes from no browser page, and passes. The server
//! sends no CORS headers, so no other origin may read what it answers.

use crate::protocol::Refusal;
use axum::extract::Request;
use axum::http::{header, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use std::net::SocketAddr;

/// Whether a connection from `peer` is from this machine. An IPv4 or IPv6
/// loopback address is, and so is an IPv4 loopback address mapped into
/// IPv6.
pub(crate) fn answers(peer: SocketAddr) -> bool {
    peer.ip().to_canonical().is_loopback()
}

/// Serves `request` if it passes the checks, and refuses it with 403
/// otherwise, as a [`Refusal`] like every other.
pub(crate) async fn guard(request: Request, next: Next) -> Response {
    let headers = request.headers();
    let host = headers.get(header::HOST).and_then(|v| v.to_str().ok());
    let Some(host) = host.filter(|host| names_this_machine(host)) else {
        return Refusal::new(
            StatusCode::FORBIDDEN,
            "this server answers only to localhost",
        )
        .into_response();
    };
    let origin = headers
        .get(header::ORIGIN)
        .map(|v| v.to_str().unwrap_or(""));
    let checked = request.method() != Method::GET || headers.contains_key(header::UPGRADE);
    if checked && origin.is_some_and(|origin| origin != format!("http://{host}")) {
        return Refusal::new(
            StatusCode::FORBIDDEN,
            "requests from other sites are refused",
        )
        .into_response();
    }
    next.run(request).await
}

/// Whether `host`, a `Host` header, names this machine by a loopback name
/// or address, with or without a port.
fn names_this_machine(host: &str) -> bool {
    // An IPv6 address comes in brackets, so its colons are no port's.
    let (name, port) = match host.strip_prefix('[') {
        Some(rest) => match rest.split_once(']') {
            Some((address, port)) => (address, port),
            None => return false,
        },
        None => match host.find(':') {
            Some(colon) => host.split_at(colon),
            None => (host, ""),
        },
    };
    let port_ok = port.is_empty()
        || port
            .strip_prefix(':')
            .is_some_and(|p| p.parse::<u16>().is_ok());
    let name = name.to_ascii_lowercase();
    port_ok
        && (name == "localhost"
            || name.ends_with(".localhost")
            || name == "127.0.0.1"
            || name == "::1")
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::routing::get;
    use axum::Router;
    use tower::ServiceExt;

    #[test]
    fn loopback_names_pass_and_others_do_not() {
        for host in [
            "localhost",
            "localhost:7855",
            "LOCALHOST:7855",
            "plot.localhost:7855",
            "127.0.0.1:7855",
            "[::1]:7855",
            "[::1]",
        ] {
            assert!(names_this_machine(host), "{host} was refused");
        }
        for host in [
            "evil.com",
            "evil.com:7855",
            "localhost.evil.com",
            "127.0.0.2:7855",
            "192.168.1.5:7855",
            "[::2]:7855",
            "localhost:x",
            "",
        ] {
            assert!(!names_this_machine(host), "{host} passed");
        }
    }

    /// A request passes when it names this machine and, as a change or as a
    /// socket's upgrade, comes from this server's own page or from no page.
    /// A link on another site may open the page.
    #[tokio::test]
    async fn a_request_passes_for_this_machine_and_from_its_own_page() {
        let app = Router::new()
            .route("/", get(|| async { "page" }).post(|| async { "set" }))
            .layer(axum::middleware::from_fn(guard));
        let local = Some("localhost:7855");
        let own = Some("http://localhost:7855");
        let other = Some("http://evil.com");
        let (page, refused) = (StatusCode::OK, StatusCode::FORBIDDEN);
        for (method, host, origin, upgrade, answer) in [
            ("GET", local, None, None, page),
            ("GET", Some("evil.com:7855"), None, None, refused),
            ("GET", None, None, None, refused),
            ("GET", local, other, None, page),
            ("GET", local, other, Some("websocket"), refused),
            ("GET", local, own, Some("websocket"), page),
            ("POST", local, other, None, refused),
            ("POST", local, own, None, page),
            ("POST", local, None, None, page),
        ] {
            let mut request = axum::http::Request::builder().method(method).uri("/");
            for (name, value) in [("host", host), ("origin", origin), ("upgrade", upgrade)] {
                if let Some(value) = value {
                    request = request.header(name, value);
                }
            }
            let request = request.body(Body::empty()).unwrap();
            let status = app.clone().oneshot(request).await.unwrap().status();
            assert_eq!(status, answer, "{method} {host:?} {origin:?} {upgrade:?}");
        }
    }
}
