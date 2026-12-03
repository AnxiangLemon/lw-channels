use std::{
    collections::HashSet,
    env,
    net::{IpAddr, Ipv6Addr},
    path::{Path, PathBuf},
};

use anyhow::{bail, Context, Result};
use reqwest::Url;
use serde::Deserialize;

const FEISHU_DOMAIN: &str = "https://open.feishu.cn";

pub struct Config {
    pub host: HostConfig,
    pub bots: Vec<BotConfig>,
}

#[derive(Clone)]
pub enum HostConfig {
    EndpointFile(PathBuf),
    Explicit { url: String, token: String },
}

pub struct BotConfig {
    pub app_id: String,
    pub app_secret: String,
    pub domain: String,
    pub display_name: Option<String>,
    pub bot_open_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    #[serde(default)]
    host: FileHost,
    bots: Vec<FileBot>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileHost {
    endpoint_file: Option<PathBuf>,
    url: Option<String>,
    token: Option<String>,
    token_env: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileBot {
    app_id: String,
    app_secret: Option<String>,
    app_secret_env: Option<String>,
    domain: Option<String>,
    display_name: Option<String>,
    bot_open_id: Option<String>,
}

#[derive(Deserialize)]
struct EndpointFile {
    protocol_version: u16,
    host: String,
    port: u16,
    token: String,
}

fn secret(inline: Option<String>, variable: Option<String>, label: &str) -> Result<String> {
    let value = match (inline, variable) {
        (Some(value), None) => value,
        (None, Some(variable)) => env::var(&variable).map_err(|error| {
            let problem = match error {
                env::VarError::NotPresent => "is unset",
                env::VarError::NotUnicode(_) => "is not valid Unicode",
            };
            anyhow::anyhow!(
                "{label}_env refers to an environment variable that {problem}. \
                     Set it in the current shell or use {label} for the literal value."
            )
        })?,
        _ => bail!("set exactly one of {label} or {label}_env"),
    };
    if value.trim().is_empty() || value.chars().any(char::is_control) {
        bail!("{label} must be nonempty and contain no control characters");
    }
    Ok(value)
}

fn ws_url(value: &str) -> Result<String> {
    let url = Url::parse(value).context("invalid LW Tools WebSocket URL")?;
    if !matches!(url.scheme(), "ws" | "wss")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        bail!("LW Tools URL must use ws:// or wss:// without user info or a fragment");
    }
    Ok(url.into())
}

fn openapi_domain(value: &str) -> Result<String> {
    let url = Url::parse(value).context("invalid Feishu OpenAPI domain")?;
    let is_loopback = url.host_str().is_some_and(|host| {
        host == "localhost"
            || host
                .trim_matches(['[', ']'])
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    if !(url.scheme() == "https" || url.scheme() == "http" && is_loopback)
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        bail!(
            "Feishu domain must be an HTTPS origin, or an HTTP loopback origin for local testing"
        );
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

impl Config {
    pub async fn load(path: &Path) -> Result<Self> {
        let content = tokio::fs::read_to_string(path)
            .await
            .with_context(|| format!("read configuration {}", path.display()))?;
        // The TOML parser's full diagnostic includes source text that may contain secrets.
        let file: FileConfig = toml::from_str(&content).map_err(|error: toml::de::Error| {
            let line = error.span().map(|span| {
                content.as_bytes()[..span.start.min(content.len())]
                    .iter()
                    .filter(|&&c| c == b'\n')
                    .count()
                    + 1
            });
            anyhow::anyhow!(
                "invalid configuration {} (line {})",
                path.display(),
                line.unwrap_or(1)
            )
        })?;
        let base = path.parent().unwrap_or_else(|| Path::new("."));
        let host = match file.host {
            FileHost {
                endpoint_file: None,
                url: Some(url),
                token,
                token_env,
            } => HostConfig::Explicit {
                url: ws_url(&url)?,
                token: secret(token, token_env, "host.token")?,
            },
            FileHost {
                endpoint_file,
                url: None,
                token: None,
                token_env: None,
            } => {
                let path = endpoint_file
                    .map(|file| base.join(file))
                    .unwrap_or_else(|| {
                        env::var_os("LWCLI_DATA_DIR")
                            .map(PathBuf::from)
                            .unwrap_or_else(|| base.to_owned())
                            .join("config")
                            .join("plugin-endpoint.json")
                    });
                HostConfig::EndpointFile(path)
            }
            _ => bail!("configure host.endpoint_file or host.url with a token"),
        };
        if file.bots.is_empty() {
            bail!("configure at least one [[bots]] entry");
        }
        let mut seen = HashSet::new();
        let mut bots = Vec::with_capacity(file.bots.len());
        for bot in file.bots {
            let app_id = bot.app_id.trim().to_owned();
            if !crate::api::valid_id(&app_id, "cli_") {
                bail!("bots.app_id must be a Feishu App ID starting with cli_");
            }
            if !seen.insert(app_id.clone()) {
                bail!("duplicate bots.app_id: {app_id}");
            }
            let bot_open_id = bot.bot_open_id.filter(|id| !id.is_empty());
            if bot_open_id
                .as_deref()
                .is_some_and(|id| !crate::api::valid_id(id, "ou_"))
            {
                bail!("bots.bot_open_id must be an open_id beginning with ou_");
            }
            bots.push(BotConfig {
                app_id,
                app_secret: secret(bot.app_secret, bot.app_secret_env, "bots.app_secret")?,
                domain: openapi_domain(bot.domain.as_deref().unwrap_or(FEISHU_DOMAIN))?,
                display_name: bot.display_name.filter(|name| !name.trim().is_empty()),
                bot_open_id,
            });
        }
        Ok(Self { host, bots })
    }
}

impl HostConfig {
    pub async fn resolve(&self) -> Result<(String, String)> {
        match self {
            Self::Explicit { url, token } => Ok((url.clone(), token.clone())),
            Self::EndpointFile(path) => {
                let content = tokio::fs::read_to_string(path)
                    .await
                    .with_context(|| format!("read LW Tools endpoint {}", path.display()))?;
                let endpoint: EndpointFile = serde_json::from_str(&content).map_err(|_| {
                    anyhow::anyhow!("invalid LW Tools endpoint JSON in {}", path.display())
                })?;
                if endpoint.protocol_version != 2 || endpoint.port == 0 {
                    bail!("LW Tools endpoint must advertise protocol version 2 and a nonzero port");
                }
                let host = match endpoint.host.as_str() {
                    "0.0.0.0" => "127.0.0.1".to_owned(),
                    "::" | "[::]" => "[::1]".to_owned(),
                    address if address.parse::<Ipv6Addr>().is_ok() => format!("[{address}]"),
                    address => address.to_owned(),
                };
                let url = ws_url(&format!("ws://{host}:{}/", endpoint.port))?;
                let token = secret(Some(endpoint.token), None, "host.token")?;
                Ok((url, token))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_credential_environment_variable_does_not_echo_its_name() {
        let variable = format!("LW_TEST_UNSET_CREDENTIAL_{}", uuid::Uuid::new_v4().simple());
        let error = secret(None, Some(variable.clone()), "bots.app_secret")
            .unwrap_err()
            .to_string();

        assert!(error.contains("bots.app_secret_env"));
        assert!(error.contains("is unset"));
        assert!(!error.contains(&variable));
    }
}
