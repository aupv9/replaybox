//! AWS Signature Version 4 for POST requests without a query.

use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

use aws_lc_rs::{digest, hmac};

/// Has no Debug on purpose.
#[derive(Clone)]
pub struct Credentials {
    pub access_key: String,
    pub secret_key: String,
    pub token: Option<String>,
}

/// The Authorization header for a request with these headers, which must have lower-case
/// names and include `host` and `x-amz-date`. The path must need no encoding.
pub fn authorization(
    headers: &BTreeMap<&str, String>,
    path: &str,
    body: &[u8],
    credentials: &Credentials,
    region: &str,
    service: &str,
) -> String {
    let mut canonical = format!("POST\n{path}\n\n");
    for (name, value) in headers {
        canonical += &format!("{name}:{value}\n");
    }
    let signed = headers.keys().copied().collect::<Vec<_>>().join(";");
    canonical += &format!("\n{signed}\n{}", sha256_hex(body));

    let time = &headers["x-amz-date"];
    let date = &time[..8];
    let scope = format!("{date}/{region}/{service}/aws4_request");
    let text = format!(
        "AWS4-HMAC-SHA256\n{time}\n{scope}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    let mut key = format!("AWS4{}", credentials.secret_key).into_bytes();
    for part in [date, region, service, "aws4_request"] {
        key = sign(&key, part);
    }
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={}",
        credentials.access_key,
        hex(&sign(&key, &text))
    )
}

fn sign(key: &[u8], text: &str) -> Vec<u8> {
    let key = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::sign(&key, text.as_bytes()).as_ref().to_vec()
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex(digest::digest(&digest::SHA256, bytes).as_ref())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// In the form of `x-amz-date`, such as 20150830T123600Z.
pub fn timestamp(time: SystemTime) -> String {
    let seconds = time
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let (days, second) = (seconds / 86400, seconds % 86400);
    // Count in years from March, whose months have lengths in a regular pattern.
    let days = days + 719_468;
    let (era, day_of_era) = (days / 146_097, days % 146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 {
        shifted + 3
    } else {
        shifted - 9
    };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
        second / 3600,
        second / 60 % 60,
        second % 60
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// The credentials, time and signatures of AWS's published test suite, which is in
    /// tests/aws-signing-test-suite/v4 of github.com/awslabs/aws-c-auth.
    fn signature(headers: &[(&'static str, &str)], body: &str, token: Option<&str>) -> String {
        let mut headers: BTreeMap<_, _> = headers
            .iter()
            .map(|(name, value)| (*name, (*value).to_owned()))
            .collect();
        headers.insert("host", "example.amazonaws.com".to_owned());
        headers.insert("x-amz-date", "20150830T123600Z".to_owned());
        let credentials = Credentials {
            access_key: "AKIDEXAMPLE".to_owned(),
            secret_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_owned(),
            token: token.map(str::to_owned),
        };
        if let Some(token) = token {
            headers.insert("x-amz-security-token", token.to_owned());
        }
        let header = authorization(
            &headers,
            "/",
            body.as_bytes(),
            &credentials,
            "us-east-1",
            "service",
        );
        let prefix = "AWS4-HMAC-SHA256 \
                      Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, ";
        assert!(header.starts_with(prefix), "{header}");
        header.rsplit_once("Signature=").unwrap().1.to_owned()
    }

    #[test]
    fn post_vanilla() {
        assert_eq!(
            signature(&[], "", None),
            "5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b"
        );
    }

    #[test]
    fn post_x_www_form_urlencoded() {
        let body = "Param1=value1";
        let hash = sha256_hex(body.as_bytes());
        let headers = [
            ("content-length", "13"),
            ("content-type", "application/x-www-form-urlencoded"),
            ("x-amz-content-sha256", hash.as_str()),
        ];
        assert_eq!(
            signature(&headers, body, None),
            "d3875051da38690788ef43de4db0d8f280229d82040bfac253562e56c3f20e0b"
        );
    }

    #[test]
    fn post_sts_header_before() {
        let token = concat!(
            "AQoDYXdzEPT//////////wEXAMPLEtc764bNrC9SAPBSM22wDOk4x4HIZ8j4FZTwdQWLWsKWHGBuFqwA",
            "eMicRXmxfpSPfIeoIYRqTflfKD8YUuwthAx7mSEI/qkPpKPi/kMcGdQrmGdeehM4IC1NtBmUpp2wUE8p",
            "hUZampKsburEDy0KPkyQDYwT7WZ0wq5VSXDvp75YU9HFvlRd8Tx6q6fE8YQcHNVXAkiY9q6d+xo0rKwT",
            "38xVqr7ZD0u0iPPkUL64lIZbqBAz+scqKmlzm8FDrypNC9Yjc8fPOLn9FX9KSYvKTr4rvx3iSIlTJabI",
            "Qwj2ICCR/oLxBA==",
        );
        assert_eq!(
            signature(&[], "", Some(token)),
            "85d96828115b5dc0cfc3bd16ad9e210dd772bbebba041836c64533a82be05ead"
        );
    }

    #[test]
    fn timestamps() {
        let format = |seconds| timestamp(UNIX_EPOCH + Duration::from_secs(seconds));
        assert_eq!(format(0), "19700101T000000Z");
        assert_eq!(format(951_782_399), "20000228T235959Z");
        assert_eq!(format(951_782_400), "20000229T000000Z");
        assert_eq!(format(1_440_938_160), "20150830T123600Z");
        assert_eq!(format(1_798_761_599), "20261231T235959Z");
        assert_eq!(format(4_107_542_400), "21000301T000000Z");
    }
}
