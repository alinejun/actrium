use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;

use actr_protocol::{ActorResult, ActrError};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use scraper::{Html, Selector};
use url::{Host, Url};

const MAX_DOCUMENT_BYTES: usize = 1024 * 1024;
const MAX_PAGE_CHARS: usize = 12_000;

pub(crate) struct Web {
    client: reqwest::Client,
}

pub(crate) struct ReadablePage {
    pub(crate) title: Option<String>,
    pub(crate) text: String,
}

impl Web {
    pub(crate) fn new() -> ActorResult<Self> {
        let client = reqwest::Client::builder()
            .user_agent("ActrResponses/1.0")
            .no_proxy()
            .dns_resolver(Arc::new(PublicDns))
            .redirect(reqwest::redirect::Policy::custom(|attempt| {
                if attempt.previous().len() >= 5 {
                    attempt.error("too many web redirects")
                } else if !is_web_url(attempt.url()) {
                    attempt.error("redirect does not lead to a public web URL")
                } else {
                    attempt.follow()
                }
            }))
            .connect_timeout(Duration::from_secs(8))
            .timeout(Duration::from_secs(18))
            .build()
            .map_err(|error| {
                ActrError::Internal(format!("could not create the web client: {error}"))
            })?;
        Ok(Self { client })
    }

    pub(crate) async fn read(&self, link: &str) -> ActorResult<ReadablePage> {
        let url = Url::parse(link)
            .map_err(|_| ActrError::InvalidArgument("invalid webpage URL".into()))?;
        let (media_type, body) = self.get(url).await?;
        if media_type.starts_with("text/plain") {
            return Ok(ReadablePage {
                title: None,
                text: body.chars().take(MAX_PAGE_CHARS).collect(),
            });
        }
        if !media_type.starts_with("text/html") && !media_type.starts_with("application/xhtml+xml")
        {
            return Err(ActrError::InvalidArgument(
                "webpage is not HTML or plain text".into(),
            ));
        }
        let html = Html::parse_document(&body);
        let title = Selector::parse("title").expect("static selector");
        let sections =
            Selector::parse("main h1, main h2, main p, article h1, article h2, article p")
                .expect("static selector");
        let fallback = Selector::parse("body h1, body h2, body p").expect("static selector");
        let extract = |selector: &Selector| {
            html.select(selector)
                .flat_map(|element| element.text().chain(std::iter::once("\n")))
                .flat_map(str::chars)
                .take(MAX_PAGE_CHARS)
                .collect::<String>()
        };
        let mut text = extract(&sections);
        if text.trim().is_empty() {
            text = extract(&fallback);
        }
        if text.trim().is_empty() {
            return Err(ActrError::Unavailable(
                "webpage has no readable text".into(),
            ));
        }
        Ok(ReadablePage {
            title: html
                .select(&title)
                .next()
                .map(|element| element.text().collect()),
            text,
        })
    }

    async fn get(&self, url: Url) -> ActorResult<(String, String)> {
        if !is_web_url(&url) {
            return Err(ActrError::InvalidArgument(
                "expected a public HTTP or HTTPS URL".into(),
            ));
        }
        let mut response = self
            .client
            .get(url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|error| {
                ActrError::Unavailable(format!("could not fetch web content: {error}"))
            })?;
        let media_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let mut body = Vec::new();
        while body.len() < MAX_DOCUMENT_BYTES {
            let Some(chunk) = response
                .chunk()
                .await
                .map_err(|_| ActrError::Unavailable("web transfer was interrupted".into()))?
            else {
                break;
            };
            body.extend_from_slice(&chunk[..chunk.len().min(MAX_DOCUMENT_BYTES - body.len())]);
        }
        Ok((media_type, String::from_utf8_lossy(&body).into_owned()))
    }
}

struct PublicDns;

impl Resolve for PublicDns {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let addresses = tokio::net::lookup_host((name.as_str(), 0))
                .await?
                .filter(|address| is_public_ip(address.ip()))
                .collect::<Vec<_>>();
            if addresses.is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "web host has no public address",
                )
                .into());
            }
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

fn is_web_url(url: &Url) -> bool {
    matches!(url.scheme(), "http" | "https")
        && url.username().is_empty()
        && url.password().is_none()
        && match url.host() {
            Some(Host::Domain(_)) => true,
            Some(Host::Ipv4(address)) => is_public_ipv4(address),
            Some(Host::Ipv6(address)) => is_public_ip(IpAddr::V6(address)),
            None => false,
        }
}

fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(address) => is_public_ipv4(address),
        IpAddr::V6(address) => match address.to_ipv4_mapped() {
            Some(address) => is_public_ipv4(address),
            None => {
                let [first, second, ..] = address.segments();
                first & 0xe000 == 0x2000 && (first, second) != (0x2001, 0x0db8)
            }
        },
    }
}

fn is_public_ipv4(address: Ipv4Addr) -> bool {
    let [first, second, third, _] = address.octets();
    !address.is_private()
        && !address.is_loopback()
        && !address.is_link_local()
        && !address.is_documentation()
        && first != 0
        && first < 224
        && !(first == 100 && (64..=127).contains(&second))
        && !(first == 198 && matches!(second, 18 | 19))
        && !(first == 192 && second == 0 && third == 0)
}
