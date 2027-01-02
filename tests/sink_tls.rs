//! The sinks are dialled over TLS with the queue hop's trust anchor and
//! client identity, each verified against its own host (`sinks::connect`).
//!
//! `platform` issues no `write-caller` leaf yet (#855), so the authority and
//! the leaf are minted per run, with the plan's name.

mod stub;

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, ExtendedKeyUsagePurpose, IsCa,
    KeyPair, KeyUsagePurpose,
};

use stub::{always, job, new_log, Answer};
use yadgar_write::config::{SinkConfig, SinksConfig};
use yadgar_write::drain::Drain;
use yadgar_write::pb::yadgar::queue::v1::{SettleKind, WriteTarget};
use yadgar_write::upstream::{UpstreamTls, QUEUE};

/// A PEM file removed on drop, named per call so parallel cases never share.
struct TempPem(PathBuf);

impl TempPem {
    fn new(what: &str, body: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "write-sink-tls-{}-{}-{what}.pem",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::write(&path, body).unwrap();
        Self(path)
    }

    fn path(&self) -> String {
        self.0.display().to_string()
    }
}

impl Drop for TempPem {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

struct Pki {
    issuer: CertifiedIssuer<'static, KeyPair>,
}

impl Pki {
    fn new() -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        params
            .distinguished_name
            .push(DnType::CommonName, "write sink-tls test authority");
        Self {
            issuer: CertifiedIssuer::self_signed(params, key).unwrap(),
        }
    }

    /// A leaf for `name`, as `platform` issues one: `commonName: <name>`.
    fn leaf(&self, name: &str, usage: ExtendedKeyUsagePurpose) -> (TempPem, TempPem) {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![name.to_string()]).unwrap();
        params.extended_key_usages = vec![usage];
        params.distinguished_name.push(DnType::CommonName, name);
        let cert = params.signed_by(&key, &self.issuer).unwrap();
        (
            TempPem::new("cert", &cert.pem()),
            TempPem::new("key", &key.serialize_pem()),
        )
    }

    fn ca(&self) -> TempPem {
        TempPem::new("ca", &self.issuer.pem())
    }
}

#[tokio::test]
async fn the_sinks_present_the_write_caller_leaf_and_verify_their_own_host() {
    let pki = Pki::new();
    let ca = pki.ca();
    let (server_cert, server_key) = pki.leaf("127.0.0.1", ExtendedKeyUsagePurpose::ServerAuth);
    let (client_cert, client_key) = pki.leaf("write-caller", ExtendedKeyUsagePurpose::ClientAuth);

    let (c, k, a) = (server_cert.path(), server_key.path(), ca.path());
    let served = yadgar_write::serve::from_lookup(|name| match name {
        "LISTEN_TLS_ENABLED" => Some("1".to_string()),
        "LISTEN_TLS_CERT_FILE" => Some(c.clone()),
        "LISTEN_TLS_KEY_FILE" => Some(k.clone()),
        "LISTEN_TLS_CLIENT_AUTH" => Some("required".to_string()),
        "LISTEN_TLS_CLIENT_CA_FILE" => Some(a.clone()),
        _ => None,
    })
    .unwrap()
    .expect("TLS is on");

    let log = new_log();
    let memory = stub::sink_over("memory", always(Answer::ok()), &log, Some(&served)).await;
    let wiki = stub::sink_over("wiki", always(Answer::ok()), &log, Some(&served)).await;
    let (queue, seen) =
        stub::queue(vec![vec![job("j1", WriteTarget::MemoryCreate, 1)]], &log).await;

    // The queue hop's settings, with a domain that names `queue`'s
    // certificate and would fail a sink's verification if it were kept.
    let (cc, ck) = (client_cert.path(), client_key.path());
    let queue_tls = UpstreamTls::from_lookup(QUEUE, |key| match key {
        "QUEUE_TLS_ENABLED" => Some("1".to_string()),
        "QUEUE_TLS_CA_FILE" => Some(a.clone()),
        "QUEUE_TLS_DOMAIN" => Some("queue.yadgar.invalid".to_string()),
        "QUEUE_TLS_CLIENT_CERT_FILE" => Some(cc.clone()),
        "QUEUE_TLS_CLIENT_KEY_FILE" => Some(ck.clone()),
        _ => None,
    })
    .unwrap()
    .expect("TLS is on");

    let sink = |port| SinkConfig {
        host: "127.0.0.1".to_string(),
        port,
        request_timeout: Duration::from_secs(14),
    };
    let config = SinksConfig {
        memory: sink(memory.port),
        wiki: Some(sink(wiki.port)),
    };
    let sinks = yadgar_write::sinks::connect(&config, Some(&queue_tls))
        .await
        .expect("a lazy dial with a usable identity");
    let mut drain = Drain::new(
        stub::channel(queue).await,
        stub::SINK_TIMEOUT,
        sinks,
        stub::config(),
    );
    drain.pass().await.unwrap();

    let outcome = seen.lock().unwrap().outcomes()[0].clone();
    assert_eq!(outcome.kind, SettleKind::Applied as i32, "{outcome:?}");
    assert_eq!(
        memory.seen.lock().unwrap().callers,
        vec![Some("write-caller".to_string())]
    );
}
