// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Digest authentication in `celld:sip`, run through a Worker.
//!
//! The digests here are computed in Rust, so that a mistake in `js/sip.js`
//! cannot agree with itself.

use super::call_tests::{line, start, Peer};
use super::tests::{start_stateless_worker, test_runtime};
use super::*;
use crate::runtime::StatelessRuntime;
use sha2::Digest as _;
use std::sync::atomic::{AtomicU64, Ordering};

/// What the host heard about logins, by transaction.
static REPORTED: Mutex<Vec<(u64, String, bool)>> = Mutex::new(Vec::new());

pub(super) fn note_auth_result(tx_id: u64, source: &str, passed: bool) {
    REPORTED.lock().unwrap().push((tx_id, source.to_string(), passed));
}

/// The login result that the Worker reported for the request behind `response`,
/// from its `X-Tx` header.
fn reported(response: &SipResponseWire) -> Vec<(String, bool)> {
    let tx_id: u64 = header(&response.headers, "x-tx").unwrap().parse().unwrap();
    let reported = REPORTED.lock().unwrap();
    let ours = reported.iter().filter(|(id, ..)| *id == tx_id);
    ours.map(|(_, source, passed)| (source.clone(), *passed)).collect()
}

fn request(method: &str, headers: &[(&str, &str)]) -> SipRequestWire {
    static NEXT_TX: AtomicU64 = AtomicU64::new(1);
    let mut all = vec![
        ("Via", "SIP/2.0/UDP 192.0.2.1:5060;branch=z9hG4bK1"),
        ("From", "<sip:alice@celld.test>;tag=a"),
        ("To", "<sip:bob@celld.test>"),
        ("Call-ID", "call-1"),
    ];
    all.extend(headers);
    SipRequestWire {
        method: method.to_string(),
        uri: "sip:bob@celld.test".to_string(),
        version: "SIP/2.0".to_string(),
        headers: all.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
        tx_id: NEXT_TX.fetch_add(1, Ordering::Relaxed),
        to_tag: Some("ours".to_string()),
        ..Default::default()
    }
}

fn peer(remote: &str) -> SipPeerWire {
    SipPeerWire {
        transport: "udp".to_string(),
        remote_address: remote.to_string(),
        local_address: "192.0.2.9:5060".to_string(),
        trusted: false,
    }
}

/// Start a Worker with this module-level code and `sip(request)` body, and give
/// it to `body`.
fn with_worker<F>(module: &str, sip: &str, body: impl FnOnce(StatelessRuntime) -> F)
where
    F: std::future::Future<Output = ()>,
{
    let src = format!(
        r#"
        import * as sip from "celld:sip";
        {module}
        export default {{
            async fetch() {{ return new Response("ok"); }},
            async sip(request) {{ {sip} }},
        }};
        "#
    );
    test_runtime().block_on(async { body(start_stateless_worker(&src)).await });
}

#[test]
fn only_the_runtime_decides_that_a_peer_is_trusted() {
    with_worker(
        "",
        r#"return request.createResponse(200, String(request.peer.trusted));"#,
        |worker| async move {
            let claims = request("INVITE", &[("X-Trusted", "true"), ("Trusted", "true")]);
            for trusted in [false, true] {
                let peer = SipPeerWire { trusted, ..peer("192.0.2.1:5060") };
                let response = worker.sip(None, claims.clone(), peer).await.unwrap().unwrap();
                assert_eq!(response.reason, trusted.to_string());
            }
        },
    );
}

// ---------------------------------------------------------------------------
// Inbound: createDigestAuthenticator()
// ---------------------------------------------------------------------------

/// Alice's password is "wonderland". `X-Skew` moves the clock and `X-Options`
/// adds options to the authenticator. The reason phrase of a 200 says how the
/// request passed.
const AUTHENTICATOR: &str = r#"
    const realNow = Date.now;
    const seen = new Map();
    const optionSets = {
        proxy: { proxy: true },
        md5: { algorithms: ["MD5"] },
        otherRealm: { realm: "other.test" },
        otherSecret: { secret: "another-secret-of-another-fleet" },
        replay: { replayStore: { async check({ nonce, nc, username, expiresAt }) {
            if (username !== "alice" || !(expiresAt > Date.now())) throw new Error("bad use");
            if (nc <= (seen.get(nonce) ?? 0)) return false;
            seen.set(nonce, nc);
            return true;
        } } },
    };
"#;

const VERIFY: &str = r#"
    const header = (name) => request.headers.get(name);
    Date.now = () => realNow() + Number(header("X-Skew") ?? 0);
    const auth = sip.createDigestAuthenticator({
        realm: "celld.test",
        secret: "a-secret-for-tests-only",
        getHa1: async ({ username, realm, algorithm }) => username === "alice"
            ? await sip.computeDigestHa1({ username, realm, password: "wonderland", algorithm })
            : null,
        ...optionSets[header("X-Options")],
    });
    const result = await auth.verify(request, { allowTrusted: header("X-Allow-Trusted") === "yes" });
    const response = result.ok
        ? request.createResponse(200, `${result.via} ${result.username ?? "-"}`)
        : result.response;
    response.headers.set("X-Tx", request.txId);
    return response;
"#;

fn with_authenticator<F>(body: impl FnOnce(StatelessRuntime) -> F)
where
    F: std::future::Future<Output = ()>,
{
    with_worker(AUTHENTICATOR, VERIFY, body);
}

fn hash(algorithm: &str, input: &str) -> String {
    let digest = match algorithm {
        "SHA-256" => sha2::Sha256::digest(input).to_vec(),
        "MD5" => md5::Md5::digest(input).to_vec(),
        other => panic!("no {other}"),
    };
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// What a phone would send. Tests change one field at a time.
#[derive(Clone)]
struct Login {
    username: &'static str,
    password: &'static str,
    algorithm: &'static str,
    method: &'static str,
    uri: String,
    nc: &'static str,
    nonce: String,
}

impl Login {
    fn alice(nonce: &str) -> Self {
        Self {
            username: "alice",
            password: "wonderland",
            algorithm: "SHA-256",
            method: "INVITE",
            uri: "sip:bob@celld.test".to_string(),
            nc: "00000001",
            nonce: nonce.to_string(),
        }
    }

    fn header(&self) -> String {
        let Self { username, password, algorithm, method, uri, nc, nonce } = self;
        let ha1 = hash(algorithm, &format!("{username}:celld.test:{password}"));
        let ha2 = hash(algorithm, &format!("{method}:{uri}"));
        let response = hash(algorithm, &format!("{ha1}:{nonce}:{nc}:c0:auth:{ha2}"));
        format!(
            "Digest username=\"{username}\", realm=\"celld.test\", nonce=\"{nonce}\", \
             uri=\"{uri}\", response=\"{response}\", algorithm={algorithm}, \
             qop=auth, nc={nc}, cnonce=\"c0\""
        )
    }
}

const SOURCE: &str = "192.0.2.1:5060";

async fn verify(
    worker: &StatelessRuntime,
    method: &str,
    headers: &[(&str, &str)],
    source: &str,
) -> SipResponseWire {
    let response = worker.sip(None, request(method, headers), peer(source)).await;
    response.unwrap().unwrap()
}

async fn invite(worker: &StatelessRuntime, authorization: &str) -> SipResponseWire {
    verify(worker, "INVITE", &[("Authorization", authorization)], SOURCE).await
}

fn challenges(response: &SipResponseWire) -> Vec<&str> {
    header_values(&response.headers, "www-authenticate").collect()
}

fn quoted<'a>(challenge: &'a str, name: &str) -> &'a str {
    let start = challenge.find(&format!("{name}=\"")).unwrap() + name.len() + 2;
    challenge[start..].split('"').next().unwrap()
}

/// A fresh nonce for [`SOURCE`].
async fn nonce(worker: &StatelessRuntime) -> String {
    let refused = verify(worker, "INVITE", &[], SOURCE).await;
    quoted(challenges(&refused)[0], "nonce").to_string()
}

/// The response is a fresh challenge. `failed` is whether it counts as a failed
/// login.
fn assert_challenged(response: &SipResponseWire, stale: bool, failed: bool, why: &str) {
    assert_eq!(response.status, 401, "{why}: {response:?}");
    let challenges = challenges(response);
    assert!(!challenges.is_empty(), "{why}");
    for challenge in challenges {
        assert_eq!(challenge.contains("stale=true"), stale, "{why}: {challenge}");
    }
    let expected = if failed { vec![(SOURCE.to_string(), false)] } else { Vec::new() };
    assert_eq!(reported(response), expected, "{why}");
}

fn assert_passed(response: &SipResponseWire, reason: &str) {
    assert_eq!((response.status, response.reason.as_str()), (200, reason), "{response:?}");
}

#[test]
fn a_challenge_offers_sha256_before_md5() {
    with_authenticator(|worker| async move {
        let refused = verify(&worker, "INVITE", &[], SOURCE).await;
        assert_challenged(&refused, false, false, "no credentials");
        let offered = challenges(&refused);
        assert_eq!(offered.len(), 2);
        for (challenge, algorithm) in offered.iter().zip(["SHA-256", "MD5"]) {
            assert!(challenge.starts_with("Digest realm=\"celld.test\", "), "{challenge}");
            assert!(challenge.contains(&format!("algorithm={algorithm}")), "{challenge}");
            assert!(challenge.contains("qop=\"auth\""), "{challenge}");
        }

        let md5 = verify(&worker, "INVITE", &[("X-Options", "md5")], SOURCE).await;
        assert_eq!(challenges(&md5).len(), 1);
        let sha = Login::alice(&nonce(&worker).await).header();
        let headers = [("X-Options", "md5"), ("Authorization", sha.as_str())];
        let refused = verify(&worker, "INVITE", &headers, SOURCE).await;
        assert_challenged(&refused, false, false, "an algorithm that was not offered");
    });
}

#[test]
fn the_right_password_passes_with_either_algorithm() {
    with_authenticator(|worker| async move {
        for algorithm in ["SHA-256", "MD5"] {
            let login = Login { algorithm, ..Login::alice(&nonce(&worker).await) };
            let response = invite(&worker, &login.header()).await;
            assert_passed(&response, "digest alice");
            assert_eq!(reported(&response), [(SOURCE.to_string(), true)]);
        }
        // MD5 is what a missing algorithm means.
        let md5 = Login { algorithm: "MD5", ..Login::alice(&nonce(&worker).await) };
        let unnamed = md5.header().replace("algorithm=MD5, ", "");
        assert_passed(&invite(&worker, &unnamed).await, "digest alice");
    });
}

#[test]
fn an_unknown_user_looks_like_a_wrong_password() {
    with_authenticator(|worker| async move {
        let mut seen = Vec::new();
        for (username, password) in
            [("alice", "wrong"), ("mallory", "wrong"), ("__proto__", ""), ("constructor", "")]
        {
            let login = Login { username, password, ..Login::alice(&nonce(&worker).await) };
            let response = invite(&worker, &login.header()).await;
            assert_challenged(&response, false, true, username);
            // Everything but the nonce and our own marker is the same.
            let nonce = quoted(challenges(&response)[0], "nonce").to_string();
            let tx = header(&response.headers, "x-tx").unwrap().to_string();
            seen.push(format!("{response:?}").replace(&nonce, "").replace(&format!("\"{tx}\""), ""));
        }
        assert!(seen.iter().all(|response| *response == seen[0]), "{seen:#?}");
    });
}

#[test]
fn a_nonce_is_good_for_one_address_and_realm_only() {
    with_authenticator(|worker| async move {
        let nonce = nonce(&worker).await;
        let good = Login::alice(&nonce).header();
        let headers = [("Authorization", good.as_str())];
        let from = |source| verify(&worker, "INVITE", &headers, source);
        assert_challenged(&from("192.0.2.2:5060").await, false, false, "another address");
        // A phone behind a NAT may come back from another port.
        assert_passed(&from("192.0.2.1:40000").await, "digest alice");
        assert_passed(&from("[::ffff:192.0.2.1]:5060").await, "digest alice");

        for options in ["otherRealm", "otherSecret"] {
            let headers = [("X-Options", options), ("Authorization", &good)];
            let response = verify(&worker, "INVITE", &headers, SOURCE).await;
            assert_challenged(&response, false, false, options);
        }

        let last = if nonce.ends_with('0') { "1" } else { "0" };
        let tampered = format!("{}{last}", &nonce[..nonce.len() - 1]);
        let (stamp, rest) = nonce.split_once('.').unwrap();
        let younger = format!("{:x}.{rest}", u64::from_str_radix(stamp, 16).unwrap() + 1);
        for forged in [tampered.as_str(), &younger, "", "abc", "0.0.0"] {
            let response = invite(&worker, &Login::alice(forged).header()).await;
            assert_challenged(&response, false, false, forged);
        }
    });
}

#[test]
fn an_expired_nonce_is_stale_and_no_failed_login() {
    with_authenticator(|worker| async move {
        let nonce = nonce(&worker).await;
        for password in ["wonderland", "wrong"] {
            let login = Login { password, ..Login::alice(&nonce) }.header();
            let later = |skew| {
                let headers = [("X-Skew", skew), ("Authorization", login.as_str())];
                let request = request("INVITE", &headers);
                worker.sip(None, request, peer(SOURCE))
            };
            let early = later("290000").await.unwrap().unwrap();
            assert_eq!(early.status == 200, password == "wonderland");
            let late = later("301000").await.unwrap().unwrap();
            assert_challenged(&late, true, false, "expired");
        }
    });
}

#[test]
fn a_replayed_nonce_count_is_stale() {
    with_authenticator(|worker| async move {
        let nonce = nonce(&worker).await;
        for (nc, password, expected) in [
            ("00000001", "wonderland", 200),
            ("00000001", "wonderland", 401),
            // A wrong password must not use up the count.
            ("0000000b", "wrong", 0),
            ("0000000a", "wonderland", 200),
            ("00000009", "wonderland", 401),
            ("0000000b", "wonderland", 200),
        ] {
            let login = Login { nc, password, ..Login::alice(&nonce) }.header();
            let headers = [("X-Options", "replay"), ("Authorization", login.as_str())];
            let response = verify(&worker, "INVITE", &headers, SOURCE).await;
            match expected {
                200 => assert_passed(&response, "digest alice"),
                401 => assert_challenged(&response, true, false, nc),
                _ => assert_challenged(&response, false, true, nc),
            }
        }
    });
}

#[test]
fn credentials_must_fit_the_request() {
    with_authenticator(|worker| async move {
        let nonce = nonce(&worker).await;
        let good = Login::alice(&nonce);
        // The same target in another spelling.
        for uri in ["sip:bob@CELLD.test", "sip:bob@celld.test:5060", "sip:bob@celld.test;transport=udp"] {
            let login = Login { uri: uri.to_string(), ..good.clone() };
            assert_passed(&invite(&worker, &login.header()).await, "digest alice");
        }
        for uri in [
            "sip:eve@celld.test",
            "sip:celld.test",
            "sip:bob@other.test",
            "sip:bob@celld.test:5070",
            "sips:bob@celld.test",
            "bob",
        ] {
            let login = Login { uri: uri.to_string(), ..good.clone() };
            assert_challenged(&invite(&worker, &login.header()).await, false, false, uri);
        }
        let register = Login { method: "REGISTER", ..good.clone() };
        assert_challenged(&invite(&worker, &register.header()).await, false, true, "another method");

        let header = good.header();
        let response = quoted(&header, "response").to_string();
        for (from, to) in [
            ("qop=auth, ", ""),
            ("qop=auth, ", "qop=auth-int, "),
            ("nc=00000001", "nc=1"),
            ("nc=00000001", "nc=0000000g"),
            ("nc=00000001", "nc=00000000"),
            ("nc=00000001, ", ""),
            (", cnonce=\"c0\"", ""),
            ("cnonce=\"c0\"", "cnonce=\"\""),
            ("username=\"alice\", ", ""),
            ("realm=\"celld.test\"", "realm=\"other.test\""),
            ("algorithm=SHA-256", "algorithm=SHA-256-sess"),
            ("algorithm=SHA-256", "algorithm=SHA-512-256"),
            ("algorithm=SHA-256, ", ""),
            (response.as_str(), "abc"),
            (response.as_str(), ""),
            ("qop=auth, ", "qop=auth, username=\"alice\", "),
            ("qop=auth, ", "qop=auth, UserName=\"mallory\", "),
            ("qop=auth, ", "qop=auth, userhash=true, "),
            ("Digest ", "Basic "),
            ("Digest ", ""),
            ("cnonce=\"c0\"", "cnonce=\"c0"),
        ] {
            let broken = header.replace(from, to);
            assert_ne!(broken, header);
            let refused = invite(&worker, &broken).await;
            assert_challenged(&refused, false, false, &format!("{from:?} -> {to:?}"));
        }
    });
}

#[test]
fn credentials_are_found_and_read_like_a_header_should_be() {
    with_authenticator(|worker| async move {
        let good = Login::alice(&nonce(&worker).await).header();
        let foreign = good.replace("realm=\"celld.test\"", "realm=\"a, Digest realm=\\\"b\"");
        for (first, second) in [
            (foreign.clone(), good.clone()),
            ("Basic YWxpY2U6d29uZGVybGFuZA==".to_string(), good.clone()),
            (format!("{foreign}, {good}"), "Basic YQ==".to_string()),
            (format!("Basic YWxpY2U6d29uZGVybGFuZA==, {good}"), foreign.clone()),
        ] {
            let headers = [("Authorization", first.as_str()), ("authorization", &second)];
            let response = verify(&worker, "INVITE", &headers, SOURCE).await;
            assert_passed(&response, "digest alice");
        }
        let odd = good
            .replace("Digest ", "DIGEST   ")
            .replace("username=", "UserName = ")
            .replace("\"alice\"", "\"al\\ice\"")
            .replace("algorithm=SHA-256", "Algorithm=\"sha-256\"")
            .replace("qop=auth", "QOP=\"auth\"")
            .replace(", ", " ,\r\n ");
        assert_passed(&invite(&worker, &odd).await, "digest alice");
    });
}

#[test]
fn a_proxy_uses_its_own_status_and_headers() {
    with_authenticator(|worker| async move {
        let options = ("X-Options", "proxy");
        let refused = verify(&worker, "INVITE", &[options], SOURCE).await;
        assert_eq!((refused.status, refused.reason.as_str()), (407, "Proxy Authentication Required"));
        assert_eq!(header(&refused.headers, "www-authenticate"), None);
        let challenge = header(&refused.headers, "proxy-authenticate").unwrap();
        let login = Login::alice(quoted(challenge, "nonce")).header();
        let misplaced = [options, ("Authorization", login.as_str())];
        assert_eq!(verify(&worker, "INVITE", &misplaced, SOURCE).await.status, 407);
        let right = [options, ("Proxy-Authorization", login.as_str())];
        assert_passed(&verify(&worker, "INVITE", &right, SOURCE).await, "digest alice");
    });
}

#[test]
fn a_trusted_source_passes_only_where_the_worker_allows_it() {
    with_authenticator(|worker| async move {
        for (trusted, allowed, status) in
            [(true, "yes", 200), (true, "no", 401), (false, "yes", 401), (false, "no", 401)]
        {
            let request = request("INVITE", &[("X-Allow-Trusted", allowed), ("X-Trusted", "true")]);
            let peer = SipPeerWire { trusted, ..peer(SOURCE) };
            let response = worker.sip(None, request, peer).await.unwrap().unwrap();
            assert_eq!(response.status, status, "{trusted} {allowed}");
            if status == 200 {
                assert_eq!(response.reason, "trusted -");
            }
        }
    });
}

#[test]
fn only_ack_cancel_and_runtime_requests_are_exempt() {
    with_authenticator(|worker| async move {
        for method in ["ACK", "CANCEL"] {
            assert_passed(&verify(&worker, method, &[], SOURCE).await, "exempt -");
        }
        let claims = [("Synthetic", "true"), ("X-Synthetic", "true"), ("Reason", "SIP;cause=408")];
        let refused = verify(&worker, "BYE", &claims, SOURCE).await;
        assert_challenged(&refused, false, false, "a header that claims to be synthetic");

        let mut own = request("BYE", &[]);
        own.synthetic = true;
        let response = worker.sip(None, own, peer(SOURCE)).await.unwrap().unwrap();
        assert_passed(&response, "exempt -");
    });
}

#[test]
fn a_misconfigured_authenticator_throws() {
    with_worker(
        "",
        r#"
        const right = { realm: "celld.test", secret: "0123456789abcdef", getHa1() {} };
        const errors = [
            { secret: undefined }, { secret: "" }, { secret: "too-short" }, { secret: 5 },
            { realm: undefined }, { realm: "" }, { realm: "a\r\nb" },
            { getHa1: undefined },
            { algorithms: [] }, { algorithms: ["SHA-512-256"] },
            { nonceTtlMs: 0 }, { replayStore: {} },
        ].map((wrong) => {
            try {
                sip.createDigestAuthenticator({ ...right, ...wrong });
                return `accepted ${JSON.stringify(wrong)}`;
            } catch (error) {
                return error instanceof TypeError && error.message.includes(Object.keys(wrong)[0])
                    ? "" : String(error);
            }
        });
        sip.createDigestAuthenticator(right);
        return request.createResponse(200, "OK", { "X-Errors": errors.filter(Boolean).join() });
        "#,
        |worker| async move {
            let response = verify(&worker, "INVITE", &[], SOURCE).await;
            assert_eq!(header(&response.headers, "x-errors"), Some(""));
        },
    );
}

// ---------------------------------------------------------------------------
// Outbound: choosing and answering a challenge
// ---------------------------------------------------------------------------

/// Run `sip` and return what it put in `X-Out`.
fn eval(sip: &str) -> String {
    let mut out = String::new();
    with_worker(
        "",
        &format!(
            r#"const out = await (async () => {{ {sip} }})();
            return request.createResponse(200, "OK", {{ "X-Out": String(out) }});"#
        ),
        |worker| async {
            let response = verify(&worker, "OPTIONS", &[], SOURCE).await;
            out = header(&response.headers, "x-out").unwrap().to_string();
            drop(worker);
        },
    );
    out
}

/// RFC 7616 Section 3.9.1. RFC 8760 uses the same calculation for SIP.
#[test]
fn the_published_digests_come_out_right() {
    let responses = eval(
        r#"
        const answer = (algorithm) => sip.buildDigestAuthHeader({
            challengeHeader: `Digest realm="http-auth@example.org", qop="auth, auth-int", ` +
                `algorithm=${algorithm}, nonce="7ypf/xlj9XXwfDPEoM4URrv/xwf94BcCAzFZH4GiTo0v", ` +
                `opaque="FQhe/qaU925kfnzjCev0ciny7QMkPqMAFRtzCUYo5tdS"`,
            username: "Mufasa",
            password: "Circle of Life",
            method: "GET",
            uri: "/dir/index.html",
            nc: 1,
            cnonce: "f2/wE4q74E6zIJEtWaHKaf5wv/H5QzzpXusqGemxURZJ",
        });
        return `${await answer("MD5")} | ${await answer("SHA-256")}`;
        "#,
    );
    let (md5, sha256) = responses.split_once(" | ").unwrap();
    assert_eq!(quoted(md5, "response"), "8ca523f5e9506fed4657c9700eebdbec");
    assert_eq!(
        quoted(sha256, "response"),
        "753927fa0e85d155564e2e272a28d1802ca10daf4496794697cf8db5856cb6c1"
    );
    assert!(sha256.contains("qop=auth, nc=00000001"), "{sha256}");
}

#[test]
fn the_strongest_challenge_is_answered() {
    // Each line: what the server offers, and which nonce the answer uses.
    let chosen = eval(
        r#"
        const offer = (algorithm, nonce, qop = 'qop="auth"') =>
            `Digest realm="r", nonce="${nonce}"` +
            (algorithm ? `, algorithm=${algorithm}` : "") + (qop ? `, ${qop}` : "");
        const cases = [
            [offer("MD5", "a"), offer("SHA-256", "b")],
            [offer("SHA-256", "a"), offer("MD5", "b")],
            [`${offer("MD5", "a")}, ${offer("SHA-256", "b")}, Basic realm="r"`],
            [offer("SHA-512-256", "a"), offer("MD5", "b")],
            [offer("SHA-512-256", "a"), offer("SHA-256", "b"), offer("MD5", "c")],
            [offer("AKAv1-MD5", "a"), offer(null, "b")],
            [offer("SHA-256", "a", 'qop="auth-int"'), offer("MD5", "b")],
            [offer("MD5", "a", null), offer("MD5", "b")],
            ["Basic realm=\"r\"", offer("md5", "b")],
        ];
        const nonces = await Promise.all(cases.map(async (challengeHeader) => {
            const header = await sip.buildDigestAuthHeader({
                challengeHeader, username: "u", password: "p", method: "INVITE", uri: "sip:x@y",
            });
            return sip.parseDigestChallenge(header).nonce;
        }));
        return nonces.join("");
        "#,
    );
    assert_eq!(chosen, "babbbbbbb");
}

#[test]
fn a_challenge_nobody_can_answer_is_an_error() {
    let errors = eval(
        r#"
        const answer = (challengeHeader) => sip.buildDigestAuthHeader({
            challengeHeader, username: "u", password: "p", method: "INVITE", uri: "sip:x@y",
        }).catch((error) => error.message);
        return [
            await answer('Digest realm="r", nonce="n", algorithm=SHA-512-256, qop="auth"'),
            await answer('Digest realm="r", nonce="n", qop="auth-int"'),
            await answer('Basic realm="r"'),
            await answer(null),
        ].map(String).join(" | ");
        "#,
    );
    let errors: Vec<_> = errors.split(" | ").collect();
    assert!(errors[0].contains("SHA-512-256 with qop=auth"), "{errors:?}");
    assert!(errors[1].contains("MD5 with qop=auth-int"), "{errors:?}");
    // Not a digest challenge, as before.
    assert_eq!(errors[2..], ["null", "null"]);
}

#[test]
fn names_with_quotes_survive_the_round_trip() {
    let read = eval(
        r#"
        const header = await sip.buildDigestAuthHeader({
            challengeHeader: 'Digest realm="a \\"quoted\\" \\\\ realm", nonce="n"',
            username: 'al"ice', password: "p", method: "INVITE", uri: "sip:x@y",
        });
        const { username, realm } = sip.parseDigestChallenge(header);
        return `${username} | ${realm}`;
        "#,
    );
    assert_eq!(read, r#"al"ice | a "quoted" \ realm"#);
}

#[test]
fn ha1_matches_an_independent_calculation() {
    let computed = eval(
        r#"
        const user = { username: "alice", realm: "celld.test", password: "wonderland" };
        return [
            await sip.computeDigestHa1(user),
            await sip.computeDigestHa1({ ...user, algorithm: "MD5" }),
            await sip.computeDigestHa1({ ...user, algorithm: "SHA-512-256" }).catch((e) => e.name),
        ].join();
        "#,
    );
    let ours = |algorithm| hash(algorithm, "alice:celld.test:wonderland");
    assert_eq!(computed, format!("{},{},TypeError", ours("SHA-256"), ours("MD5")));
}

/// `send()` has to look at every challenge, not only the first.
#[test]
fn send_answers_the_strongest_challenge_and_our_own_authenticator() {
    let _guard = test_runtime().block_on(super::tests::TEST_SIP_SERVER_LOCK.lock());
    with_worker(
        AUTHENTICATOR,
        &format!(
            r#"
            if (request.method !== "OPTIONS") {{ {VERIFY} }}
            const response = await sip.send(new sip.SipRequest("REGISTER", request.uri, {{
                headers: {{
                    From: "<sip:alice@celld.test>;tag=a", To: "<sip:alice@celld.test>",
                    "Call-ID": "login", CSeq: "1 REGISTER",
                }},
            }}), {{ auth: {{ username: "alice", password: "wonderland" }} }});
            return request.createResponse(response.status, response.reason);
            "#
        ),
        |worker| async move {
            let addr = start(Some(worker.clone()), SipConfig::default()).await;
            let mut ask = request("OPTIONS", &[]);
            ask.uri = format!("sip:{addr}");
            let response = worker.sip(None, ask, peer(SOURCE)).await.unwrap().unwrap();
            assert_passed(&response, "digest alice");
        },
    );
}

/// The limits on the network hear that a Worker accepted a login.
#[test]
fn a_login_over_the_network_earns_the_reserved_capacity() {
    let _guard = test_runtime().block_on(super::tests::TEST_SIP_SERVER_LOCK.lock());
    // Of the four handlers at a time, strangers may use three.
    let config = SipConfig {
        admission: celld_logic::sip_admission::AdmissionConfig {
            max_dispatches: 4,
            ..Default::default()
        },
        ..SipConfig::default()
    };
    let handler =
        format!(r#"if (request.method !== "REGISTER") await new Promise(() => {{}}); {VERIFY}"#);
    with_worker(AUTHENTICATOR, &handler, |worker| async move {
        let server = start(Some(worker), config).await;
        let phone = Peer::bind().await;
        let register = phone.request("REGISTER", server, "");
        phone.send(&register, server).await;
        let (refused, _) = phone.expect("401").await;
        let login = Login {
            method: "REGISTER",
            uri: register.split(' ').nth(1).unwrap().to_string(),
            ..Login::alice(quoted(line(&refused, "WWW-Authenticate"), "nonce"))
        };
        let extra = format!("Authorization: {}\r\n", login.header());
        let register = phone.request("REGISTER", server, &extra);
        phone.send(&register.replace("branch=z9hG4bK", "branch=z9hG4bK2"), server).await;
        phone.expect("200 digest alice").await;
        assert!(crate::metrics::render().contains("celld_sip_logins_total{result=\"passed\"} 1\n"));

        let four_running = async {
            for call in 3..7 {
                let invite = phone.request("INVITE", server, "");
                let branch = format!("branch=z9hG4bK{call}");
                phone.send(&invite.replace("branch=z9hG4bK", &branch), server).await;
                while stats().unwrap().admission.dispatches != call - 2 {
                    crate::asyncrt::sleep(std::time::Duration::from_millis(5)).await;
                }
            }
        };
        let limit = std::time::Duration::from_secs(5);
        crate::asyncrt::timeout(limit, four_running)
            .await
            .unwrap_or_else(|_| panic!("{:?}", stats()));
    });
}

// ---------------------------------------------------------------------------
// Our own tag
// ---------------------------------------------------------------------------

#[test]
fn an_application_can_choose_the_tag_of_its_responses() {
    with_worker(
        "",
        r#"
        const given = request.toTag;
        if (request.headers.has("X-Choose")) {
            try { request.toTag = request.headers.get("X-Choose"); }
            catch (error) { return request.createResponse(500, error.name); }
        }
        return request.createResponse(200, String(given));
        "#,
        |worker| async move {
            let first = verify(&worker, "INVITE", &[], SOURCE).await;
            assert_eq!(first.reason, "ours");
            assert_eq!(header(&first.headers, "to"), Some("<sip:bob@celld.test>;tag=ours"));
            let chosen = verify(&worker, "INVITE", &[("X-Choose", "mine")], SOURCE).await;
            assert_eq!(header(&chosen.headers, "to"), Some("<sip:bob@celld.test>;tag=mine"));
            for bad in ["", "a b", "a;b", "a\r\nb"] {
                let refused = verify(&worker, "INVITE", &[("X-Choose", bad)], SOURCE).await;
                assert_eq!(refused.reason, "TypeError", "{bad:?}");
            }

            // Inside a call the tag is settled.
            let mut bye = request("BYE", &[("X-Choose", "mine")]);
            bye.to_tag = None;
            bye.headers[2].1 = "\"a>;tag=b\" <sip:bob@celld.test;tag=no>;x=y;TAG=yes".to_string();
            let refused = worker.sip(None, bye.clone(), peer(SOURCE)).await.unwrap().unwrap();
            assert_eq!(refused.reason, "TypeError");
            bye.headers.pop();
            let response = worker.sip(None, bye, peer(SOURCE)).await.unwrap().unwrap();
            assert_eq!(response.reason, "yes");
        },
    );
}

// ---------------------------------------------------------------------------
// createNonceCounter()
// ---------------------------------------------------------------------------

#[test]
fn a_nonce_counter_is_strict_bounded_and_cleans_up() {
    use crate::js::{CellJob, CellStorage, Compat, RequestBody, Worker, WorkerConfig, WorkerConfigOptions};
    let src = r#"
        import { DurableObject } from "cloudflare:workers";
        import { createNonceCounter } from "celld:sip";
        export class Nonces extends DurableObject {
            async fetch() {
                const realNow = Date.now();
                const counter = createNonceCounter(this.ctx.storage, { maxPerUser: 3 });
                const use = (nonce, nc, username = "alice", expiresAt = realNow + 1_000) =>
                    counter.check({ nonce, nc, username, expiresAt });
                const rows = () => this.ctx.storage.sql
                    .exec("SELECT COUNT(*) AS n FROM sip_nonce_counts").one().n;
                const strict = [
                    await use("a", 1), await use("a", 1), await use("a", 10),
                    await use("a", 9), await use("a", 11),
                ];
                // The limit is per user, and a full table forgets nothing.
                const bounded = [
                    await use("b", 1), await use("c", 1), await use("d", 1),
                    await use("a", 12), await use("a", 12), await use("e", 1, "bob"),
                ];
                const full = rows();
                Date.now = () => realNow + 1_000;
                const later = [
                    await use("a", 13),
                    await use("f", 1, "alice", realNow + 9_000),
                ];
                return Response.json({ strict, bounded, full, later, left: rows() });
            }
        }
        export default { fetch() { return new Response("ok"); } };
    "#;
    test_runtime().block_on(async {
        let config = WorkerConfig::new(WorkerConfigOptions {
            src: src.to_string(),
            script_name: "sip-nonces".to_string(),
            do_classes: vec!["Nonces".to_string()],
            bindings: Vec::new(),
            r2_bindings: Vec::new(),
            d1_bindings: Vec::new(),
            kv_bindings: Vec::new(),
            queue_bindings: Vec::new(),
            queue_consumers: Vec::new(),
            workflow_bindings: Vec::new(),
            vars: Vec::new(),
            node: "node-1".to_string(),
            modules: Vec::new(),
            compat: Compat::default(),
        });
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("do.sqlite");
        let namespace = crate::engine_api::namespace_key("sip-nonces", "Nonces");
        let id = crate::js::durable_object_id_for_name(&namespace, "one");
        let scope = format!("Nonces:{}", crate::js::durable_object_id_hex(&id));
        let mut worker = Worker::load_config(Arc::new(config)).unwrap();
        let storage = CellStorage {
            path: path.to_str().unwrap(),
            epoch: 1,
            replicated_wake: false,
            vfs: None,
        };
        worker.own_cell(&scope, Some(storage)).unwrap();
        let slot = crate::pool::Slot::loaded_worker(worker);
        let (reply, response) = oneshot::channel();
        let job = CellJob::Fetch {
            request_id: None,
            scope,
            name: Some("one".to_string()),
            url: "http://do/".to_string(),
            method: "GET".to_string(),
            body: RequestBody::Bytes(bytes::Bytes::new()),
            headers: Vec::new(),
            reply,
            order: None,
        };
        crate::asyncrt::spawn(crate::runtime::drive_cell(slot.affiliate(), job, None, None))
            .detach();
        let body = response.await.unwrap().unwrap().body;
        let json: serde_json::Value = serde_json::from_slice(&body)
            .unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&body)));
        assert_eq!(
            json,
            serde_json::json!({
                "strict": [true, false, true, false, true],
                "bounded": [true, true, false, true, false, true],
                "full": 4,
                "later": [false, true],
                "left": 1,
            })
        );
    });
}

// ---------------------------------------------------------------------------
// Claiming a call before its first response
// ---------------------------------------------------------------------------

/// A CANCEL is never challenged. So that a Worker can tell the ones for calls it
/// let in, it puts a tag of its own in a 100, and finds it in the CANCEL. If the
/// CANCEL came first, the 100 is refused.
#[test]
fn a_cancel_carries_the_tag_the_worker_claimed_the_call_with() {
    for (claim_after_ms, expected) in [(0, "cancel mine"), (400, "refused")] {
        let _guard = test_runtime().block_on(super::tests::TEST_SIP_SERVER_LOCK.lock());
        let handler = format!(
            r#"
            const tell = (what) => sip.send(new sip.SipRequest("OPTIONS", "sip:peer", {{
                headers: {{
                    From: "<sip:worker@celld.test>;tag=w", To: "<sip:peer@celld.test>",
                    "Call-ID": crypto.randomUUID(), CSeq: "1 OPTIONS", "X-Told": what,
                }},
            }}), {{ destination: request.peer.remoteAddress }}).catch(() => {{}});
            const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
            if (request.method === "CANCEL") {{
                if (request.toTag === "mine") await tell(`cancel ${{request.toTag}}`);
                return;
            }}
            await sleep({claim_after_ms});
            request.toTag = "mine";
            const To = `${{request.headers.get("To")}};tag=${{request.toTag}}`;
            try {{ await request.reply(100, "Trying", {{ To }}); }}
            catch {{ await tell("refused"); return; }}
            await sleep(1000);
            "#
        );
        with_worker("", &handler, |worker| async move {
            let server = start(Some(worker), SipConfig::default()).await;
            let phone = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let addr = phone.local_addr().unwrap();
            let message = |method: &str| {
                format!(
                    "{method} sip:bob@celld.test SIP/2.0\r\n\
                     Via: SIP/2.0/UDP {addr};branch=z9hG4bK-{addr};rport\r\n\
                     From: <sip:alice@celld.test>;tag=a\r\nTo: <sip:bob@celld.test>\r\n\
                     Call-ID: {addr}\r\nCSeq: 1 {method}\r\nContent-Length: 0\r\n\r\n"
                )
            };
            let mut buf = vec![0; 8192];
            let conversation = async {
                phone.send_to(message("INVITE").as_bytes(), server).await.unwrap();
                if claim_after_ms == 0 {
                    // The runtime's own 100 has no tag.
                    loop {
                        let (n, _) = phone.recv_from(&mut buf).await.unwrap();
                        if String::from_utf8_lossy(&buf[..n]).contains(";tag=mine") {
                            break;
                        }
                    }
                }
                phone.send_to(message("CANCEL").as_bytes(), server).await.unwrap();
                loop {
                    let (n, _) = phone.recv_from(&mut buf).await.unwrap();
                    let text = String::from_utf8_lossy(&buf[..n]).to_string();
                    if let Some(told) = text.split("X-Told: ").nth(1) {
                        return told.lines().next().unwrap().to_string();
                    }
                }
            };
            let limit = std::time::Duration::from_secs(5);
            let told = crate::asyncrt::timeout(limit, conversation).await.expect("an answer");
            assert_eq!(told, expected);
        });
    }
}

#[test]
fn a_ringing_timeout_carries_our_tag_too() {
    let invite = request("INVITE", &[("CSeq", "3 INVITE")]);
    let cancel = build_synthetic_ending(&invite, Ending::RingTimeout);
    assert_eq!(cancel.to_tag, invite.to_tag);
    // A tag in To would mean the end of a re-INVITE, not of the call.
    assert_eq!(header(&cancel.headers, "to"), Some("<sip:bob@celld.test>"));
}
