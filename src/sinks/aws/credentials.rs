//! Credentials from the same places and in the same order as the AWS SDKs, except for
//! the files in ~/.aws, which are for people.

use std::{
    env, fs,
    net::IpAddr,
    sync::Mutex,
    time::{Duration, Instant},
};

use percent_encoding::utf8_percent_encode;
use ureq::http;

use super::{FORM, code_in, field_in, signature::Credentials};

/// Of one lookup, which may take several requests.
const TIMEOUT: Duration = Duration::from_secs(3);
/// After a failed lookup. Meanwhile the previous credentials stay in use, if any.
const RETRY_DELAY: Duration = Duration::from_secs(5);
/// Metadata services keep credentials valid for at least five minutes more.
const METADATA_LIFETIME: Duration = Duration::from_secs(120);
/// STS gives out credentials for an hour.
const ROLE_LIFETIME: Duration = Duration::from_secs(45 * 60);

const CONTAINER_HOST: &str = "http://169.254.170.2";
const INSTANCE_HOST: &str = "http://169.254.169.254";
const INSTANCE_ROLES: &str = "latest/meta-data/iam/security-credentials/";

enum Source {
    Fixed(Credentials),
    /// A Kubernetes service account with an IAM role.
    WebIdentity {
        endpoint: String,
        role: String,
        session: String,
        token_file: String,
    },
    /// An ECS task or EKS Pod Identity.
    Container {
        url: String,
        token: Option<String>,
        token_file: Option<String>,
    },
    /// An EC2 instance, with IMDSv2.
    Instance {
        endpoint: String,
    },
}

#[derive(Default)]
struct Cache {
    current: Option<(Credentials, Instant)>,
    failed: Option<(String, Instant)>,
}

pub struct Provider {
    source: Source,
    public: ureq::Agent,
    /// Metadata services are on the machine itself, so never behind a proxy.
    local: ureq::Agent,
    cache: Mutex<Cache>,
}

impl Provider {
    /// `domain` is where the default STS endpoint of the region is.
    pub fn from_env(public: ureq::Agent, region: &str, domain: &str) -> Result<Self, String> {
        let local = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            .proxy(None)
            .build();
        Ok(Self {
            source: source_from_env(region, domain)?,
            public,
            local: local.into(),
            cache: Mutex::default(),
        })
    }

    /// Returns within a few seconds. The error is fit for logs.
    pub fn get(&self) -> Result<Credentials, String> {
        if let Source::Fixed(credentials) = &self.source {
            return Ok(credentials.clone());
        }
        let lifetime = match self.source {
            Source::WebIdentity { .. } => ROLE_LIFETIME,
            _ => METADATA_LIFETIME,
        };
        // Others wait here for the same lookup instead of making their own.
        let mut cache = self.cache.lock().expect("credentials lock");
        let fresh = |since: Instant, limit| since.elapsed() < limit;
        if let Some((credentials, since)) = &cache.current
            && fresh(*since, lifetime)
        {
            return Ok(credentials.clone());
        }
        if !matches!(&cache.failed, Some((_, since)) if fresh(*since, RETRY_DELAY)) {
            match self.look_up(Instant::now() + TIMEOUT) {
                Ok(credentials) => {
                    cache.current = Some((credentials, Instant::now()));
                    cache.failed = None;
                }
                Err(reason) => cache.failed = Some((reason, Instant::now())),
            }
        }
        match (&cache.current, &cache.failed) {
            (Some((credentials, _)), _) => Ok(credentials.clone()),
            (None, Some((reason, _))) => Err(format!("no AWS credentials: {reason}")),
            (None, None) => unreachable!("a lookup succeeds or fails"),
        }
    }

    /// Look them up again next time, because AWS refused them.
    pub fn forget(&self) {
        self.cache.lock().expect("credentials lock").current = None;
    }

    fn look_up(&self, deadline: Instant) -> Result<Credentials, String> {
        match &self.source {
            Source::Fixed(credentials) => Ok(credentials.clone()),
            Source::WebIdentity {
                endpoint,
                role,
                session,
                token_file,
            } => {
                let token = read_token(token_file)?;
                let encode = |text| utf8_percent_encode(text, FORM).to_string();
                let body = format!(
                    "Action=AssumeRoleWithWebIdentity&Version=2011-06-15&DurationSeconds=3600\
                     &RoleArn={}&RoleSessionName={}&WebIdentityToken={}",
                    encode(role),
                    encode(session),
                    encode(&token)
                );
                let request = http::Request::post(endpoint)
                    .header("Content-Type", "application/x-www-form-urlencoded");
                let answer = ask(&self.public, "STS", request, body, deadline)?;
                let field = |name| field_in(&answer, name).map(str::to_owned);
                Ok(Credentials {
                    access_key: field("AccessKeyId").ok_or("unexpected answer from STS")?,
                    secret_key: field("SecretAccessKey").ok_or("unexpected answer from STS")?,
                    token: field("SessionToken"),
                })
            }
            Source::Container {
                url,
                token,
                token_file,
            } => {
                // The file is replaced from time to time.
                let token = match token_file {
                    Some(path) => Some(read_token(path)?),
                    None => token.clone(),
                };
                let mut request = http::Request::get(url);
                if let Some(token) = token {
                    request = request.header("Authorization", token);
                }
                self.metadata("the container endpoint", request, deadline)
            }
            Source::Instance { endpoint } => {
                const NAME: &str = "the instance metadata service";
                let request = http::Request::put(format!("{endpoint}/latest/api/token"))
                    .header("x-aws-ec2-metadata-token-ttl-seconds", "60");
                let token = ask(&self.local, NAME, request, String::new(), deadline)?;
                let get = |path: &str| {
                    http::Request::get(format!("{endpoint}/{INSTANCE_ROLES}{path}"))
                        .header("x-aws-ec2-metadata-token", &token)
                };
                let role = ask(&self.local, NAME, get(""), String::new(), deadline)?;
                self.metadata(NAME, get(role.trim()), deadline)
            }
        }
    }

    fn metadata(
        &self,
        name: &str,
        request: http::request::Builder,
        deadline: Instant,
    ) -> Result<Credentials, String> {
        let answer = ask(&self.local, name, request, String::new(), deadline)?;
        let answer: serde_json::Value = serde_json::from_str(&answer).unwrap_or_default();
        let field = |name: &str| answer[name].as_str().map(str::to_owned);
        match (field("AccessKeyId"), field("SecretAccessKey")) {
            (Some(access_key), Some(secret_key)) => Ok(Credentials {
                access_key,
                secret_key,
                token: field("Token"),
            }),
            _ => Err(format!("unexpected answer from {name}")),
        }
    }
}

fn ask(
    agent: &ureq::Agent,
    name: &str,
    request: http::request::Builder,
    body: String,
    deadline: Instant,
) -> Result<String, String> {
    let request = request
        .body(body)
        .map_err(|_| format!("the settings for {name} are not valid"))?;
    let request = agent
        .configure_request(request)
        .timeout_global(Some(deadline.saturating_duration_since(Instant::now())))
        .build();
    let answer = agent
        .run(request)
        .and_then(|mut response| Ok((response.status(), response.body_mut().read_to_string()?)));
    match answer {
        Ok((status, text)) if status.is_success() => Ok(text),
        Ok((status, text)) => Err(format!(
            "{name} returned {} {}",
            status.as_u16(),
            code_in(&text)
        )),
        Err(error) => Err(format!("{name}: {error}")),
    }
}

fn read_token(path: &str) -> Result<String, String> {
    match fs::read_to_string(path) {
        Ok(token) => Ok(token.trim().to_owned()),
        Err(error) => Err(format!("cannot read the token file: {error}")),
    }
}

/// Empty counts as unset, as in the SDKs.
pub fn setting(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.is_empty())
}

fn source_from_env(region: &str, domain: &str) -> Result<Source, String> {
    if let (Some(access_key), Some(secret_key)) = (
        setting("AWS_ACCESS_KEY_ID"),
        setting("AWS_SECRET_ACCESS_KEY"),
    ) {
        return Ok(Source::Fixed(Credentials {
            access_key,
            secret_key,
            token: setting("AWS_SESSION_TOKEN"),
        }));
    }
    if let (Some(token_file), Some(role)) = (
        setting("AWS_WEB_IDENTITY_TOKEN_FILE"),
        setting("AWS_ROLE_ARN"),
    ) {
        // The cluster's own region, which may be the only one a private network reaches.
        let region = setting("AWS_REGION")
            .or_else(|| setting("AWS_DEFAULT_REGION"))
            .unwrap_or_else(|| region.to_owned());
        return Ok(Source::WebIdentity {
            endpoint: setting("AWS_ENDPOINT_URL_STS")
                .or_else(|| setting("AWS_ENDPOINT_URL"))
                .unwrap_or_else(|| format!("https://sts.{region}.{domain}")),
            role,
            session: setting("AWS_ROLE_SESSION_NAME").unwrap_or_else(|| "relaybox".to_owned()),
            token_file,
        });
    }
    let container = setting("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
        .map(|path| format!("{CONTAINER_HOST}{path}"))
        .or_else(|| setting("AWS_CONTAINER_CREDENTIALS_FULL_URI"));
    if let Some(url) = container {
        if !is_trusted(&url) {
            return Err(
                "AWS_CONTAINER_CREDENTIALS_FULL_URI must be https or a local address".into(),
            );
        }
        return Ok(Source::Container {
            url,
            token: setting("AWS_CONTAINER_AUTHORIZATION_TOKEN"),
            token_file: setting("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"),
        });
    }
    if setting("AWS_EC2_METADATA_DISABLED").is_some_and(|value| value.eq_ignore_ascii_case("true"))
    {
        return Err("no AWS credentials are configured".into());
    }
    Ok(Source::Instance {
        endpoint: setting("AWS_EC2_METADATA_SERVICE_ENDPOINT")
            .map_or(INSTANCE_HOST.to_owned(), |url| {
                url.trim_end_matches('/').to_owned()
            }),
    })
}

/// The same rule as in the SDKs: without TLS only loopback and the addresses of ECS and EKS.
fn is_trusted(url: &str) -> bool {
    let Ok(uri) = url.parse::<http::Uri>() else {
        return false;
    };
    let host = uri.host().unwrap_or_default();
    let address = host.trim_start_matches('[').trim_end_matches(']');
    uri.scheme_str() == Some("https")
        || host == "localhost"
        || matches!(address, "169.254.170.2" | "169.254.170.23" | "fd00:ec2::23")
        || address.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plaintext_is_for_known_local_addresses() {
        for url in [
            "http://169.254.170.23/v1/credentials",
            "http://[fd00:ec2::23]/v1/credentials",
            "http://127.0.0.1:1/x",
            "http://localhost/x",
            "https://example.com/x",
        ] {
            assert!(is_trusted(url), "{url}");
        }
        for url in ["http://example.com/x", "http://169.254.169.254/x", "/x"] {
            assert!(!is_trusted(url), "{url}");
        }
    }

    #[test]
    fn threads_share_a_lookup_that_hangs() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let local: ureq::Agent = ureq::Agent::config_builder().proxy(None).build().into();
        let provider = Provider {
            source: Source::Container {
                url: format!("http://{}", listener.local_addr().unwrap()),
                token: None,
                token_file: None,
            },
            public: local.clone(),
            local,
            cache: Mutex::default(),
        };
        let started = Instant::now();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| assert!(provider.get().is_err()));
            }
        });
        // One after another they would hold their events for longer than a lease.
        assert!(started.elapsed() < 2 * TIMEOUT);
    }
}
