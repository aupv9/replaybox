//! Database connections. A remote server is only reached over TLS with a verified
//! certificate, unless the connection string opts out with `sslmode=disable`.

use std::{error::Error, net::IpAddr, path::Path, sync::Arc};

use postgres::{
    Client, Config, NoTls,
    config::{Host, SslMode},
};
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use tokio_postgres_rustls::MakeRustlsConnect;

#[derive(Clone)]
pub struct Database {
    pub config: Config,
    tls: Option<MakeRustlsConnect>,
}

impl Database {
    /// `ca_file` replaces the system's trusted certificates.
    pub fn new(mut config: Config, ca_file: Option<&Path>) -> Result<Self, Box<dyn Error>> {
        let encrypt = match config.get_ssl_mode() {
            SslMode::Disable => false,
            // The default. It would silently fall back to plaintext, so only the
            // local machine, where a proxy or socket may be listening, gets that.
            SslMode::Prefer => !is_local(&config),
            _ => true,
        };
        if !encrypt {
            config.ssl_mode(SslMode::Disable);
            return Ok(Self { config, tls: None });
        }
        config.ssl_mode(SslMode::Require);
        let tls = MakeRustlsConnect::new(client_config(ca_file)?);
        Ok(Self {
            config,
            tls: Some(tls),
        })
    }

    pub fn connect(&self) -> Result<Client, postgres::Error> {
        match &self.tls {
            Some(tls) => self.config.connect(tls.clone()),
            None => self.config.connect(NoTls),
        }
    }
}

/// Every host must be local, and so must every `hostaddr`, which is where the
/// connection really goes when it is given.
fn is_local(config: &Config) -> bool {
    config.get_hosts().iter().all(|host| match host {
        Host::Tcp(name) => {
            name == "localhost" || name.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
        }
        #[cfg(unix)]
        Host::Unix(_) => true,
    }) && config.get_hostaddrs().iter().all(IpAddr::is_loopback)
}

pub(crate) fn client_config(ca_file: Option<&Path>) -> Result<ClientConfig, Box<dyn Error>> {
    let mut roots = RootCertStore::empty();
    if let Some(path) = ca_file {
        for certificate in CertificateDer::pem_file_iter(path)? {
            roots.add(certificate?)?;
        }
    } else {
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    }
    if roots.is_empty() {
        return Err("no trusted certificates found".into());
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    Ok(ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encrypts(url: &str) -> bool {
        let ca = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/ca-example.pem");
        let config = url.parse().unwrap();
        Database::new(config, Some(Path::new(ca)))
            .unwrap()
            .tls
            .is_some()
    }

    #[test]
    fn only_local_servers_default_to_plaintext() {
        assert!(!encrypts("postgres://u@localhost/db"));
        assert!(!encrypts("postgres://u@127.0.0.1/db"));
        assert!(!encrypts("postgres://u@[::1]/db"));
        assert!(!encrypts("host=/run/postgresql user=u"));
        assert!(encrypts("postgres://u@db.internal/db"));
        assert!(encrypts("postgres://u@10.0.0.5/db?sslmode=prefer"));
        assert!(encrypts("host=localhost,db.internal user=u"));
        assert!(encrypts("host=localhost hostaddr=10.0.0.5 user=u"));
        assert!(encrypts("hostaddr=10.0.0.5 user=u"));
    }

    #[test]
    fn sslmode_overrides_the_default() {
        assert!(encrypts("postgres://u@localhost/db?sslmode=require"));
        assert!(!encrypts("postgres://u@db.internal/db?sslmode=disable"));
    }
}
