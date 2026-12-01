use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::tungstenite::handshake::server;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::{tungstenite, WebSocketStream};

use super::json_compression::{JSON_COMPRESSION_PARAM, JSON_COMPRESSION_ZLIB};

pub(crate) const SUBPROTOCOL: &str = "foxglove.sdk.v1";

/// Query parameter by which a reconnecting client offers back the advertisement
/// token it was given last time.
const ADVERTISEMENT_TOKEN_PARAM: &str = "advertisement_token";

/// Outcome of a successful handshake.
pub(crate) struct Handshake<S> {
    pub stream: WebSocketStream<S>,
    /// Token offered by the client, if any. Clients that do not implement the
    /// extension never send it and are served normally. An empty value means
    /// the client speaks the extension but has nothing cached (first connect):
    /// it cannot suppress the catalogue, but it opts into token pushes.
    pub advertisement_token: Option<String>,
    /// Whether the client asked for large JSON messages to be sent compressed.
    pub json_compression: bool,
}

/// Extracts the advertisement token from a request query string. Presence of
/// the parameter is meaningful on its own (extension opt-in), so empty values
/// are preserved as `Some("")` rather than dropped -- including the valueless
/// form `?advertisement_token` without an `=`, which is how Dart's `Uri`
/// renders an empty-valued query parameter.
fn parse_advertisement_token(query: Option<&str>) -> Option<String> {
    parse_query_param(query, ADVERTISEMENT_TOKEN_PARAM)
}

/// Whether the request asks for compressed JSON in a scheme this server
/// implements. Any other value is declined by sending plain JSON.
fn parse_json_compression(query: Option<&str>) -> bool {
    parse_query_param(query, JSON_COMPRESSION_PARAM).as_deref() == Some(JSON_COMPRESSION_ZLIB)
}

fn parse_query_param(query: Option<&str>, name: &str) -> Option<String> {
    query?.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        (key == name).then(|| value.to_string())
    })
}

/// Add the subprotocol header to the response if the client requested it. If the client requests
/// subprotocols which don't contain ours, or does not include the expected header, return a 400.
pub(crate) async fn do_handshake<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
) -> Result<Handshake<S>, tungstenite::Error> {
    let mut advertisement_token = None;
    let mut json_compression = false;
    let stream = tokio_tungstenite::accept_hdr_async(
        stream,
        |req: &server::Request, mut res: server::Response| {
            advertisement_token = parse_advertisement_token(req.uri().query());
            json_compression = parse_json_compression(req.uri().query());

            let protocol_headers = req.headers().get_all("sec-websocket-protocol");
            for header in &protocol_headers {
                if header
                    .to_str()
                    .unwrap_or_default()
                    .split(',')
                    .any(|v| v.trim() == SUBPROTOCOL)
                {
                    res.headers_mut().insert(
                        "sec-websocket-protocol",
                        HeaderValue::from_static(SUBPROTOCOL),
                    );
                    return Ok(res);
                }
            }

            let resp = server::Response::builder()
                .status(400)
                .body(Some(
                    "Missing expected sec-websocket-protocol header".into(),
                ))
                .unwrap();

            Err(resp)
        },
    )
    .await?;

    Ok(Handshake {
        stream,
        advertisement_token,
        json_compression,
    })
}

#[cfg(test)]
mod tests {
    use super::{parse_advertisement_token, parse_json_compression};

    #[test]
    fn json_compression_requires_the_known_scheme() {
        assert!(parse_json_compression(Some("json_compression=zlib")));
        assert!(parse_json_compression(Some(
            "advertisement_token&json_compression=zlib"
        )));
        assert!(!parse_json_compression(None));
        assert!(!parse_json_compression(Some("advertisement_token=abc")));
        assert!(!parse_json_compression(Some("json_compression")));
        assert!(!parse_json_compression(Some("json_compression=zstd")));
    }

    #[test]
    fn parses_token_from_query() {
        assert_eq!(
            parse_advertisement_token(Some("advertisement_token=abc123")),
            Some("abc123".to_string())
        );
        assert_eq!(
            parse_advertisement_token(Some("foo=1&advertisement_token=abc123&bar=2")),
            Some("abc123".to_string())
        );
    }

    #[test]
    fn absent_token_is_none() {
        assert_eq!(parse_advertisement_token(None), None);
        assert_eq!(parse_advertisement_token(Some("")), None);
        assert_eq!(parse_advertisement_token(Some("foo=1")), None);
    }

    #[test]
    fn empty_token_is_present() {
        // Bare presence is the extension opt-in for token pushes.
        assert_eq!(
            parse_advertisement_token(Some("advertisement_token=")),
            Some(String::new())
        );
        // Dart's Uri renders an empty value with no '=' at all.
        assert_eq!(
            parse_advertisement_token(Some("advertisement_token")),
            Some(String::new())
        );
        assert_eq!(
            parse_advertisement_token(Some("foo=1&advertisement_token")),
            Some(String::new())
        );
    }
}
