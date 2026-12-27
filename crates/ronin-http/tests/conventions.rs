//! Conventions every route shares (API-004, API-008; recorded scenario
//! `conventions.toml`; jobs HTTP API plan H10, Q48–Q54).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::response::Response;
use common::{SOME_ADDR, recorded, writable_api, writable_api_with_clock};
use http_body_util::BodyExt;
use ronin_http::response::pretty_flag;
use ronin_http::{Api, router};
use serde_json::{Value, json};
use tower::ServiceExt;

/// `method uri` with `headers` against `api`.
async fn call(
    api: &Api,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> Response {
    let mut request = Request::builder().method(method).uri(uri);
    for (k, v) in headers {
        request = request.header(*k, *v);
    }
    router(api.clone())
        .oneshot(request.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap()
}

async fn bytes(r: Response) -> Vec<u8> {
    r.into_body().collect().await.unwrap().to_bytes().to_vec()
}

/// A recorded raw body, with its addresses made ronin's.
fn raw(step: &str) -> String {
    let body = &recorded("conventions", step)["body"];
    let raw = body.get("body").unwrap_or(body)["raw"].as_str().unwrap();
    raw.replace("<addr>", SOME_ADDR)
}

fn header<'a>(r: &'a Response, name: &str) -> Option<&'a str> {
    r.headers().get(name).map(|v| v.to_str().unwrap())
}

const REGISTER: &str = r#"{"Job": {"ID": "web", "Name": "web", "Type": "batch", "Datacenters": ["*"],
  "TaskGroups": [{"Name": "g", "Count": 1, "Tasks": [{"Name": "t", "Driver": "raw_exec",
  "Config": {"command": "/bin/true"}, "Resources": {"CPU": 50, "MemoryMB": 32}}]}]}}"#;

mod pretty {
    use super::*;

    // req: API-004 (pretty is on when present, unless its value is exactly
    // 0, as recorded)
    #[test]
    fn the_pretty_flag() {
        for on in ["", "true", "false", "FALSE", "f", "no", "00", "1", "-1"] {
            assert!(pretty_flag(Some(on)), "{on:?}");
        }
        assert!(!pretty_flag(None));
        assert!(!pretty_flag(Some("0")));
    }

    // req: API-004 (the recorded pretty bodies: 4-space indent, a trailing
    // newline; =0 is minimized; a JSON string is formatted too)
    #[tokio::test]
    async fn pretty_matches_the_recording() {
        let (api, _log) = writable_api();
        for (uri, step) in [
            ("/v1/status/peers?pretty", "pretty"),
            ("/v1/status/peers?pretty=false", "pretty-false"),
            ("/v1/status/peers?pretty=0", "pretty-zero"),
            ("/v1/status/leader?pretty", "pretty-string"),
        ] {
            let r = call(&api, "GET", uri, &[], "").await;
            assert_eq!(r.status(), StatusCode::OK);
            assert_eq!(
                String::from_utf8(bytes(r).await).unwrap(),
                raw(step),
                "{uri}"
            );
        }
        let empty = call(&api, "GET", "/v1/jobs?pretty", &[], "").await;
        assert_eq!(bytes(empty).await, b"[]\n");
    }

    /// The answer to `GET uri` of a route that answers `json`.
    async fn answer(uri: &str, json: String) -> Response {
        use axum::http::header::CONTENT_TYPE;
        let route = || async { ([(CONTENT_TYPE, "application/json")], json) };
        let app = axum::Router::new()
            .route("/", axum::routing::get(route))
            .layer(axum::middleware::from_fn_with_state(
                common::api(&ronin_state::StateStore::new()),
                ronin_http::conventions::pretty,
            ));
        let request = Request::builder().uri(uri).body(Body::empty()).unwrap();
        app.oneshot(request).await.unwrap()
    }

    // req: API-004 (a body that claims JSON but does not parse passes
    // unchanged)
    #[tokio::test]
    async fn broken_json_passes_unchanged() {
        let r = answer("/?pretty", "{".into()).await;
        assert_eq!(bytes(r).await, b"{");
    }

    // req: API-004, ARC-6 (ronin's own limit: what would grow over 1 MiB and
    // over 16 times its length, as deep nesting does, is sent as it is)
    #[tokio::test]
    async fn pretty_growth_is_bounded() {
        // `n` zeros in `depth` nested arrays.
        for (depth, n, formatted) in [
            (120, 10, true),      // about 250 times, to 60 KB
            (1, 300_000, true),   // about 4 times, to 2 MB
            (120, 10_000, false), // about 240 times, to 5 MB
        ] {
            let zeros = vec!["0"; n].join(",");
            let json = format!("{}{zeros}{}", "[".repeat(depth), "]".repeat(depth));
            let plain = answer("/", json.clone()).await;
            let r = answer("/?pretty", json.clone()).await;
            assert_eq!(r.status(), plain.status());
            if !formatted {
                assert_eq!(r.headers(), plain.headers());
            }
            let body = String::from_utf8(bytes(r).await).unwrap();
            assert!(
                body.len() <= (16 * json.len()).max(1 << 20),
                "{}",
                body.len()
            );
            assert_eq!(body != json, formatted, "{depth} {n}");
            let minimized: String = body.split_whitespace().collect();
            assert!(minimized == json, "{depth} {n}");
        }
    }

    // req: API-004 (writes are formatted too, and keep their index header)
    #[tokio::test]
    async fn pretty_formats_writes() {
        let (api, _log) = writable_api();
        let r = call(&api, "PUT", "/v1/jobs?pretty", &[], REGISTER).await;
        assert_eq!(r.status(), StatusCode::OK);
        assert!(header(&r, "x-nomad-index").is_some());
        let text = String::from_utf8(bytes(r).await).unwrap();
        assert!(text.starts_with("{\n    \"EvalCreateIndex\": "), "{text}");
        assert!(text.ends_with("}\n"));
    }

    // req: API-004 (text errors pass unchanged; the index, leader and
    // next-token headers survive; Content-Length is the new body's)
    #[tokio::test]
    async fn pretty_leaves_text_alone() {
        let (api, _log) = writable_api();
        let r = call(&api, "GET", "/v1/job/gone?pretty", &[], "").await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        assert!(header(&r, "x-nomad-index").is_some());
        assert_eq!(header(&r, "x-nomad-knownleader"), Some("true"));
        assert_eq!(bytes(r).await, raw("pretty-error").as_bytes());
        for id in ["a", "b"] {
            call(
                &api,
                "PUT",
                "/v1/jobs",
                &[],
                &REGISTER.replace("\"web\"", &format!("\"{id}\"")),
            )
            .await;
        }
        let r = call(&api, "GET", "/v1/jobs?pretty&per_page=1", &[], "").await;
        assert_eq!(header(&r, "x-nomad-nexttoken"), Some("b"));
        let length = header(&r, "content-length").map(|l| l.parse::<usize>().unwrap());
        let body = bytes(r).await;
        if let Some(length) = length {
            assert_eq!(length, body.len());
        }
        let list: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(list.as_array().unwrap().len(), 1);
        assert_eq!(list[0]["ID"], json!("a"));
        // Formatted and compressed: the next token and the index survive.
        let r = call(
            &api,
            "GET",
            "/v1/jobs?pretty&per_page=1",
            &[("accept-encoding", "gzip")],
            "",
        )
        .await;
        assert_eq!(header(&r, "x-nomad-nexttoken"), Some("b"));
        assert!(header(&r, "x-nomad-index").is_some());
        assert_eq!(header(&r, "content-encoding"), Some("gzip"));
        let mut text = String::new();
        std::io::Read::read_to_string(
            &mut flate2::read::GzDecoder::new(bytes(r).await.as_slice()),
            &mut text,
        )
        .unwrap();
        assert!(text.starts_with("[\n    {\n"), "{text}");
    }
}

mod compression {
    use super::*;
    use std::io::Read as _;

    fn decoded(coding: Option<&str>, body: &[u8]) -> String {
        let mut text = String::new();
        match coding {
            Some("gzip") => {
                flate2::read::GzDecoder::new(body)
                    .read_to_string(&mut text)
                    .unwrap();
            }
            Some("deflate") => {
                flate2::read::DeflateDecoder::new(body)
                    .read_to_string(&mut text)
                    .unwrap();
            }
            None => text = String::from_utf8(body.to_vec()).unwrap(),
            Some(other) => panic!("coding {other}"),
        }
        text
    }

    /// The coding (if any) and decoded body of `GET uri` with
    /// `Accept-Encoding: accept`.
    async fn fetch(api: &Api, uri: &str, accept: &str) -> (Option<String>, String) {
        let r = call(api, "GET", uri, &[("accept-encoding", accept)], "").await;
        let coding = header(&r, "content-encoding").map(str::to_owned);
        let body = bytes(r).await;
        let text = decoded(coding.as_deref(), &body);
        (coding, text)
    }

    // req: API-008 (compression follows Accept-Encoding as recorded: gzip,
    // raw deflate, the highest q wins; q=0, *, and upper case are not
    // compressed)
    #[tokio::test]
    async fn compression_follows_accept_encoding() {
        let (api, _log) = writable_api();
        let plain =
            String::from_utf8(bytes(call(&api, "GET", "/v1/status/peers", &[], "").await).await)
                .unwrap();
        for (step, accept) in [
            ("gzip", "gzip"),
            ("deflate", "deflate"),
            ("deflate-preferred", "deflate, gzip;q=0.5"),
            ("gzip-refused", "gzip;q=0"),
            ("star", "*"),
            ("upper-case", "GZIP"),
        ] {
            let want = recorded("conventions", step);
            let (coding, text) = fetch(&api, "/v1/status/peers", accept).await;
            assert_eq!(
                coding.as_deref(),
                want["headers"]["content-encoding"].as_str(),
                "{accept}"
            );
            assert_eq!(text, plain, "{accept}");
        }
        let (coding, text) = fetch(&api, "/v1/job/gone", "gzip").await;
        assert_eq!((coding.as_deref(), text), (Some("gzip"), raw("gzip-error")));
    }

    // req: API-008 (forms not recorded: a tie prefers gzip; parameters with
    // spaces; a malformed q refuses the coding; unknown codings are
    // ignored; several headers are read together)
    #[tokio::test]
    async fn accept_encoding_forms() {
        let (api, _log) = writable_api();
        for (accept, want) in [
            ("gzip, deflate", Some("gzip")),
            ("deflate, gzip", Some("gzip")),
            ("gzip ; q=0.5, deflate;q=0.4", Some("gzip")),
            ("gzip;q=x", None),
            ("gzip;q=0.0", None),
            ("br, zstd", None),
            ("", None),
            ("deflate;q=1.0, gzip;q=0.9", Some("deflate")),
            ("gzip;q=1.000", Some("gzip")),
            ("gzip;q=1.5", None),
            ("gzip;q=0.0001", None),
            ("gzip;q=10", None),
            ("gzip;q=.5", None),
            ("gzip;q=0.a", None),
            ("gzip;level=1", Some("gzip")),
            ("gzip;Q=0", None),
            ("gzip;q=+.5", None),
            ("gzip;Q=0.1, deflate", Some("deflate")),
        ] {
            let (coding, _) = fetch(&api, "/v1/status/peers", accept).await;
            assert_eq!(coding.as_deref(), want, "{accept:?}");
        }
        let r = call(
            &api,
            "GET",
            "/v1/status/peers",
            &[("accept-encoding", "br"), ("accept-encoding", "deflate")],
            "",
        )
        .await;
        assert_eq!(header(&r, "content-encoding"), Some("deflate"));
    }

    // req: API-008 (a pretty answer is compressed after formatting)
    #[tokio::test]
    async fn compressed_pretty() {
        let (api, _log) = writable_api();
        let (coding, text) = fetch(&api, "/v1/status/peers?pretty", "gzip").await;
        assert_eq!(
            (coding.as_deref(), text),
            (Some("gzip"), raw("gzip-pretty"))
        );
    }
}

mod shared_headers {
    use super::*;

    /// A read, a write, a 404, a 500 and a status route.
    async fn five(api: &Api) -> Vec<Response> {
        vec![
            call(api, "GET", "/v1/jobs", &[], "").await,
            call(api, "PUT", "/v1/jobs", &[], REGISTER).await,
            call(api, "GET", "/v1/job/gone", &[], "").await,
            call(
                api,
                "POST",
                "/v1/node/n1/eligibility",
                &[],
                r#"{"Eligibility":"maybe"}"#,
            )
            .await,
            call(api, "GET", "/v1/status/leader", &[], "").await,
        ]
    }

    // req: API-008 (every answer carries Vary: Accept-Encoding)
    #[tokio::test]
    async fn vary_on_every_response() {
        let (api, _log) = writable_api();
        for r in five(&api).await {
            assert_eq!(
                header(&r, "vary"),
                Some("Accept-Encoding"),
                "{}",
                r.status()
            );
        }
    }

    // req: API-004 (every answer carries X-Nomad-Protocol, as recorded)
    #[tokio::test]
    async fn the_protocol_header() {
        let (api, _log) = writable_api();
        let want = recorded("conventions", "status")["headers"]["x-nomad-protocol"].clone();
        for r in five(&api).await {
            assert_eq!(
                header(&r, "x-nomad-protocol"),
                want.as_str(),
                "{}",
                r.status()
            );
        }
    }

    // req: API-001 (HEAD is refused like any other method, as recorded: 405,
    // text/plain, no body, the length of "Invalid method")
    #[tokio::test]
    async fn head_is_refused() {
        let (api, _log) = writable_api();
        for (uri, step) in [
            ("/v1/job/gone", "head-read"),
            ("/v1/status/peers", "head-status"),
            ("/v1/jobs", "head-read"),
        ] {
            let want = recorded("conventions", step);
            let r = call(&api, "HEAD", uri, &[], "").await;
            assert_eq!(
                u64::from(r.status().as_u16()),
                want["status"].as_u64().unwrap(),
                "{uri}"
            );
            assert_eq!(
                header(&r, "content-type"),
                want["headers"]["content-type"].as_str()
            );
            assert_eq!(header(&r, "content-length"), Some("14"), "{uri}");
            assert_eq!(bytes(r).await, b"", "{uri}");
        }
    }

    // req: API-001 (a method a route does not take is refused as recorded:
    // 405 "Invalid method", text/plain, no Allow, the protocol header; an
    // unknown path is an empty 404 with neither; both compressed when asked)
    #[tokio::test]
    async fn refused_methods_and_unknown_paths() {
        use std::io::Read as _;
        let (api, _log) = writable_api();
        for (method, uri, accept, step) in [
            ("OPTIONS", "/v1/jobs", "", "options-jobs"),
            ("DELETE", "/v1/status/peers", "", "method-refused"),
            ("PATCH", "/v1/job/gone", "gzip", "method-refused-gzip"),
            ("GET", "/v1/nope", "", "unknown-path"),
            ("OPTIONS", "/v1/nope", "gzip", "unknown-path-gzip"),
        ] {
            let want = recorded("conventions", step);
            let headers: Vec<(&str, &str)> = if accept.is_empty() {
                vec![]
            } else {
                vec![("accept-encoding", accept)]
            };
            let r = call(&api, method, uri, &headers, "").await;
            assert_eq!(
                u64::from(r.status().as_u16()),
                want["status"].as_u64().unwrap(),
                "{step}"
            );
            for name in [
                "content-type",
                "content-encoding",
                "vary",
                "x-nomad-protocol",
                "allow",
            ] {
                assert_eq!(
                    header(&r, name),
                    want["headers"][name].as_str(),
                    "{step}: {name}"
                );
            }
            let gzip = header(&r, "content-encoding") == Some("gzip");
            let body = bytes(r).await;
            let mut text = String::new();
            if gzip {
                flate2::read::GzDecoder::new(body.as_slice())
                    .read_to_string(&mut text)
                    .unwrap();
            } else {
                text = String::from_utf8(body).unwrap();
            }
            assert_eq!(text, raw(step), "{step}");
        }
    }
}

mod trailing_slashes {
    use super::*;

    /// The recorded headers of a step that `r` must match: present with the
    /// same value, or absent.
    fn same_headers(r: &Response, step: &str) {
        let want = recorded("conventions", step);
        for name in [
            "content-type",
            "location",
            "vary",
            "x-nomad-protocol",
            "x-nomad-lastcontact",
            "x-nomad-knownleader",
        ] {
            assert_eq!(
                header(r, name),
                want["headers"][name].as_str(),
                "{step}: {name}"
            );
        }
        assert_eq!(
            header(r, "x-nomad-index").is_some(),
            want["headers"]["x-nomad-index"].is_string(),
            "{step}: x-nomad-index"
        );
    }

    /// The recorded body text of `step` (raw or text).
    fn body_text(step: &str) -> String {
        let body = &recorded("conventions", step)["body"];
        body.get("raw")
            .or_else(|| body.get("text"))
            .and_then(Value::as_str)
            .unwrap()
            .to_owned()
    }

    // req: API-001 (a bare prefix redirects to itself with `/`, the query
    // kept; GET carries the HTML link, other methods nothing; plan Q65)
    #[tokio::test]
    async fn bare_prefixes_redirect() {
        let (api, _log) = writable_api();
        for (method, uri, step) in [
            ("GET", "/v1/job", "redirect-job"),
            ("GET", "/v1/job?pretty", "redirect-job-query"),
            ("PUT", "/v1/job", "redirect-job-put"),
            ("GET", "/v1/node", "redirect-node"),
            ("GET", "/v1/allocation", "redirect-allocation"),
            ("GET", "/v1/evaluation", "redirect-evaluation"),
            ("GET", "/v1/deployment", "redirect-deployment"),
        ] {
            let r = call(&api, method, uri, &[], r#"{"Job": {"ID": "x"}}"#).await;
            assert_eq!(r.status(), StatusCode::TEMPORARY_REDIRECT, "{step}");
            same_headers(&r, step);
            assert_eq!(
                String::from_utf8(bytes(r).await).unwrap(),
                body_text(step),
                "{step}"
            );
        }
        let r = call(&api, "GET", "/v1/jobs/", &[], "").await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND, "/v1/jobs/ is unknown");
        assert_eq!(header(&r, "x-nomad-protocol"), None);
    }

    // req: API-001 (the link in a redirect is HTML-escaped as Go escapes
    // it; a query with `&` and `'` keeps them in Location)
    #[tokio::test]
    async fn redirect_links_are_escaped() {
        assert_eq!(
            ronin_http::conventions::html_escaped(r#"/a?b=1&c='<>"'"#),
            "/a?b=1&amp;c=&#39;&lt;&gt;&#34;&#39;"
        );
        let (api, _log) = writable_api();
        let r = call(&api, "GET", "/v1/job?a=1&b='x'", &[], "").await;
        assert_eq!(header(&r, "location"), Some("/v1/job/?a=1&b='x'"));
        assert_eq!(
            String::from_utf8(bytes(r).await).unwrap(),
            "<a href=\"/v1/job/?a=1&amp;b=&#39;x&#39;\">Temporary Redirect</a>.\n\n"
        );
    }

    // req: API-001, API-003 (`<prefix>/` reads the ID "": each route's
    // recorded answer; plan Q65)
    #[tokio::test]
    async fn a_slash_reads_the_empty_id() {
        let (api, _log) = writable_api();
        for (uri, step) in [
            ("/v1/job/", "slash-job"),
            ("/v1/node/", "slash-node"),
            ("/v1/allocation/", "slash-allocation"),
            ("/v1/evaluation/", "slash-evaluation"),
        ] {
            let r = call(&api, "GET", uri, &[], "").await;
            let want = recorded("conventions", step);
            assert_eq!(
                u64::from(r.status().as_u16()),
                want["status"].as_u64().unwrap(),
                "{step}"
            );
            same_headers(&r, step);
            assert_eq!(
                String::from_utf8(bytes(r).await).unwrap(),
                body_text(step),
                "{step}"
            );
        }
    }

    // req: API-003 (only the empty ID is the recorded length error: other
    // unknown IDs, short or full, stay 404; plan Q65)
    #[tokio::test]
    async fn other_unknown_ids_stay_404() {
        let (api, _log) = writable_api();
        for uri in [
            "/v1/allocation/abc",
            "/v1/evaluation/abc",
            "/v1/allocation/00000000-0000-0000-0000-000000000000",
            "/v1/evaluation/00000000-0000-0000-0000-000000000000",
        ] {
            let r = call(&api, "GET", uri, &[], "").await;
            assert_eq!(r.status(), StatusCode::NOT_FOUND, "{uri}");
        }
    }
}

mod uuid_prefixes {
    use super::*;

    // req: API-004 (a UUID prefix with an odd number of digits or a non-hex
    // character is the recorded 500; hyphens are dropped; plan Q63)
    #[tokio::test]
    async fn uuid_prefixes_as_recorded() {
        let (api, _log) = writable_api();
        for route in ["evaluations", "allocations", "nodes"] {
            for (tag, prefix) in [
                ("odd", "4"),
                ("hex", "4x"),
                ("both", "xyz"),
                ("hyphen", "00-00000000"),
            ] {
                if (route, tag) == ("nodes", "hyphen") {
                    // Not recorded: its index follows the client node.
                    continue;
                }
                let step = format!("prefix-{route}-{tag}");
                let r = call(
                    &api,
                    "GET",
                    &format!("/v1/{route}?prefix={prefix}"),
                    &[],
                    "",
                )
                .await;
                let want = recorded("conventions", &step);
                assert_eq!(
                    u64::from(r.status().as_u16()),
                    want["status"].as_u64().unwrap(),
                    "{step}"
                );
                assert_eq!(
                    header(&r, "content-type"),
                    want["headers"]["content-type"].as_str(),
                    "{step}"
                );
                assert_eq!(
                    String::from_utf8(bytes(r).await).unwrap(),
                    raw(&step),
                    "{step}"
                );
            }
        }
        let r = call(&api, "GET", "/v1/jobs?prefix=w", &[], "").await;
        assert_eq!(r.status(), StatusCode::OK, "a job prefix is plain text");
        let r = call(&api, "GET", "/v1/allocations?prefix=A-b", &[], "").await;
        assert_eq!(r.status(), StatusCode::OK, "upper-case hex is hex");
    }
}

mod last_contact_and_tokens {
    use super::*;

    // req: API-004, BQ-3 (every state read carries X-Nomad-LastContact: 0,
    // 200 or 404, plain, stale or blocking; status routes and writes carry
    // none, as recorded)
    #[tokio::test]
    async fn every_state_read_carries_last_contact() {
        let (api, _log, clock) = writable_api_with_clock();
        let register = call(&api, "PUT", "/v1/jobs", &[], REGISTER).await;
        assert_eq!(
            header(&register, "x-nomad-lastcontact"),
            recorded("conventions", "register")["headers"]["x-nomad-lastcontact"].as_str()
        );
        for (uri, step) in [
            ("/v1/job/gone", "read"),
            ("/v1/job/gone?stale", "read-stale"),
            ("/v1/job/gone?index=1000000&wait=10ms", "read-blocking"),
            ("/v1/status/leader", "status"),
        ] {
            let want = recorded("conventions", step);
            // The blocking read waits on the API's fake clock: run it on
            // a task and move the clock past its wait.
            let request = tokio::spawn({
                let api = api.clone();
                async move { call(&api, "GET", uri, &[], "").await }
            });
            while !request.is_finished() {
                tokio::task::yield_now().await;
                clock.advance(std::time::Duration::from_secs(1));
            }
            let r = request.await.unwrap();
            assert_eq!(
                header(&r, "x-nomad-lastcontact"),
                want["headers"]["x-nomad-lastcontact"].as_str(),
                "{uri}"
            );
        }
        for uri in [
            "/v1/jobs",
            "/v1/job/web",
            "/v1/evaluations/count",
            "/v1/nodes",
        ] {
            let r = call(&api, "GET", uri, &[], "").await;
            assert_eq!(r.status(), StatusCode::OK, "{uri}");
            assert_eq!(header(&r, "x-nomad-lastcontact"), Some("0"), "{uri}");
        }
        let bad = call(&api, "GET", "/v1/jobs?index=x", &[], "").await;
        assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            header(&bad, "x-nomad-lastcontact"),
            None,
            "a malformed query is no read"
        );
    }

    // req: API-004 (token headers and ?token= are ignored without ACLs, as
    // recorded; a write with a token is written)
    #[tokio::test]
    async fn tokens_are_ignored() {
        let (api, _log) = writable_api();
        let plain = bytes(call(&api, "GET", "/v1/job/gone", &[], "").await).await;
        for (uri, headers, step) in [
            (
                "/v1/job/gone",
                vec![("x-nomad-token", "garbage")],
                "token-header",
            ),
            (
                "/v1/job/gone",
                vec![("authorization", "Bearer garbage")],
                "token-bearer",
            ),
            (
                "/v1/job/gone",
                vec![("authorization", "Basic eDp5")],
                "token-basic",
            ),
            ("/v1/job/gone?token=x", vec![], "token-query"),
        ] {
            let want = recorded("conventions", step);
            let r = call(&api, "GET", uri, &headers, "").await;
            assert_eq!(
                u64::from(r.status().as_u16()),
                want["status"].as_u64().unwrap(),
                "{step}"
            );
            assert_eq!(bytes(r).await, plain, "{step}");
        }
        let written = call(&api, "PUT", "/v1/jobs", &[("x-nomad-token", "t")], REGISTER).await;
        assert_eq!(written.status(), StatusCode::OK);
        let job = call(&api, "GET", "/v1/job/web", &[], "").await;
        assert_eq!(job.status(), StatusCode::OK);
    }
}
