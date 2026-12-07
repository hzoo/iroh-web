use std::{fmt, ops::Deref, str::FromStr, sync::Arc};

use n0_error::stack_error;
use serde::{Deserialize, Serialize};
use url::Url;

/// A URL identifying a relay server.
///
/// It is cheaply clonable, as the underlying type is wrapped into an `Arc`.  The main type
/// under the hood though is [`Url`].
///
/// To create a [`RelayUrl`] use the `From<Url>` implementation.
///
/// It is encouraged to use a fully-qualified DNS domain name in the URL.  Meaning a DNS
/// name which ends in a `.`, e.g, in `relay.example.com.`.  Otherwise the DNS resolution of
/// your local host or network could interpret the DNS name as relative and in some
/// configurations might cause additional delays or even connection problems.
#[derive(
    Clone, derive_more::Display, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
// iroh-web patch: deserialize through `From<Url>` so relay URLs inside tickets
// and discovery records are normalized too.
#[serde(from = "Url")]
pub struct RelayUrl(Arc<Url>);

impl From<Url> for RelayUrl {
    fn from(url: Url) -> Self {
        Self(Arc::new(without_root_dot(url)))
    }
}

// iroh-web patch (https://github.com/n0-computer/iroh/issues/4519):
// WebKit rejects TLS certificates for a DNS hostname with a terminal dot, and
// n0's default relay URLs have one. Strip it at the RelayUrl boundary so the
// defaults and every relay URL learned from a peer use the plain hostname.
fn without_root_dot(mut url: Url) -> Url {
    if let Some(host) = url.domain() {
        let trimmed = host.trim_end_matches('.');
        if !trimmed.is_empty() && trimmed.len() != host.len() {
            let trimmed = trimmed.to_owned();
            let _ = url.set_host(Some(&trimmed));
        }
    }
    url
}

/// Can occur when parsing a string into a [`RelayUrl`].
#[stack_error(derive, add_meta)]
#[error("Failed to parse relay URL")]
pub struct RelayUrlParseError(#[error(std_err)] url::ParseError);

/// Support for parsing strings directly.
///
/// If you need more control over the error first create a [`Url`] and use [`RelayUrl::from`]
/// instead.
impl FromStr for RelayUrl {
    type Err = RelayUrlParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let inner = Url::from_str(s).map_err(RelayUrlParseError::new)?;
        Ok(RelayUrl::from(inner))
    }
}

impl From<RelayUrl> for Url {
    fn from(value: RelayUrl) -> Self {
        Arc::unwrap_or_clone(value.0)
    }
}

/// Dereferences to the wrapped [`Url`].
///
/// Note that [`DerefMut`] is not implemented on purpose, so this type has more flexibility
/// to change the inner later.
///
/// [`DerefMut`]: std::ops::DerefMut
impl Deref for RelayUrl {
    type Target = Url;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl fmt::Debug for RelayUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("RelayUrl")
            .field(&DbgStr(self.0.as_str()))
            .finish()
    }
}

/// Helper struct to format a &str without allocating a String.
///
/// Maybe this is entirely unneeded and the compiler would be smart enough to never allocate
/// the String anyway.  Who knows.  Writing this was faster than checking the assembler
/// output.
struct DbgStr<'a>(&'a str);

impl fmt::Debug for DbgStr<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, r#""{}""#, self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_relay_url_debug_display() {
        let url = RelayUrl::from(Url::parse("https://example.com").unwrap());

        assert_eq!(format!("{url:?}"), r#"RelayUrl("https://example.com/")"#);

        assert_eq!(format!("{url}"), "https://example.com/");
    }

    #[test]
    fn strips_root_dot_and_keeps_everything_else() {
        for scheme in ["https", "wss"] {
            let url: RelayUrl = format!("{scheme}://relay.example.com.:8443/relay?x=1")
                .parse()
                .unwrap();
            assert_eq!(
                url.as_str(),
                format!("{scheme}://relay.example.com:8443/relay?x=1")
            );
        }
        for input in [
            "https://relay.example.com/",
            "http://127.0.0.1:3340/",
            "https://[::1]:8443/",
        ] {
            assert_eq!(input.parse::<RelayUrl>().unwrap().as_str(), input);
        }
    }

    #[test]
    fn strips_root_dot_when_deserializing() {
        let url: RelayUrl = serde_json::from_str(r#""https://relay.example.com./""#).unwrap();
        assert_eq!(url.as_str(), "https://relay.example.com/");
    }

    #[test]
    fn without_root_dot_does_not_panic_on_malformed_or_multi_dot_hosts() {
        let multi: RelayUrl = "https://relay.example.com../".parse().unwrap();
        assert_eq!(multi.as_str(), "https://relay.example.com/");
        let dot_only: RelayUrl = "https://./".parse().unwrap();
        assert_eq!(dot_only.as_str(), "https://./");
        let numeric: RelayUrl = "https://999.999.999.999../".parse().unwrap();
        assert_eq!(numeric.as_str(), "https://999.999.999.999../");
    }
}
