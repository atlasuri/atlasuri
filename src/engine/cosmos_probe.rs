//! Account-level, read-only Cosmos DB NoSQL preflight.
use super::context::{ResettableCookieJar, VuContext};
use crate::{
    dsl::dsl_parser::Step,
    profiles::{AuthProfile, ConnectionProtocol, tls_validate::http_client},
};
use anyhow::{Context, Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use openssl::{hash::MessageDigest, pkey::PKey, sign::Signer};

pub(super) async fn check(step: &Step, ctx: &VuContext) -> Result<(bool, String)> {
    let pm = ctx.pools();
    let profiles = pm.resolve_step_profiles(step, &ctx.profile_defaults)?;
    let connection = profiles.connection.as_ref().map(|c| &c.spec);
    ensure!(
        connection.is_none_or(|c| c.protocol == ConnectionProtocol::Http),
        "Cosmos DB NoSQL requires an HTTP connection profile"
    );
    let endpoint = step
        .endpoint
        .as_deref()
        .or_else(|| connection.and_then(|c| c.base_url.as_deref()))
        .context("missing Cosmos DB NoSQL HTTPS endpoint")?;
    let endpoint = pm
        .resolver
        .resolve_str(&ctx.try_interpolate(endpoint)?)
        .await?;
    let mut url = url::Url::parse(&endpoint).context("invalid Cosmos DB NoSQL endpoint")?;
    ensure!(
        url.scheme() == "https"
            && url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none(),
        "Cosmos DB NoSQL requires an HTTPS account root URL"
    );
    url.set_path("/dbs");
    // A bearer profile carries the account key as a secret reference. Only the
    // signed authorization value goes on the wire.
    let auth = profiles
        .auth
        .as_ref()
        .context("missing Cosmos DB account key profile")?;
    let AuthProfile::Bearer { token } = auth.spec() else {
        anyhow::bail!("Cosmos DB NoSQL requires a bearer profile containing an account key");
    };
    let token = pm.resolver.resolve_str(token).await?;
    let key = STANDARD
        .decode(token.trim())
        .ok()
        .filter(|key| !key.is_empty())
        .context("invalid Base64 Cosmos DB account key")?;
    let tls = match profiles.tls {
        Some(tls) => {
            let material = tls.spec.load_resolved_material(&pm.resolver).await?;
            ensure!(
                !material.insecure_skip_verify && !material.starttls,
                "Cosmos DB NoSQL requires TLS certificate verification"
            );
            Some(material)
        }
        None => None,
    };
    let client = http_client::<ResettableCookieJar>(None, tls.as_ref(), None, None, false)?;
    let date = chrono::Utc::now()
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string();
    let signature = authorization(&key, &date)?;
    let mut header = reqwest::header::HeaderValue::from_str(&signature)?;
    header.set_sensitive(true);
    let status = client
        .get(url)
        .header(reqwest::header::AUTHORIZATION, header)
        .header("x-ms-date", date)
        .header("x-ms-version", "2018-12-31")
        .header("x-ms-max-item-count", "1")
        .send()
        .await?
        .status();
    Ok((
        status == reqwest::StatusCode::OK,
        format!(
            "Cosmos DB NoSQL database list returned HTTP {}",
            status.as_u16()
        ),
    ))
}

fn authorization(key: &[u8], date: &str) -> Result<String> {
    let key = PKey::hmac(key)?;
    let mut signer = Signer::new(MessageDigest::sha256(), &key)?;
    signer.update(format!("get\ndbs\n\n{}\n\n", date.to_ascii_lowercase()).as_bytes())?;
    let signature = STANDARD.encode(signer.sign_to_vec()?);
    let token = format!("type=master&ver=1.0&sig={signature}");
    Ok(url::form_urlencoded::byte_serialize(token.as_bytes()).collect())
}
