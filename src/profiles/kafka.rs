use super::models::{ProfileError, REDACTED_SENTINEL};
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaSecurity {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security_protocol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sasl: Option<Sasl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_string: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub azure_entra: Option<TokenProvider>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pkcs12_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pkcs12_password: Option<String>,
}
impl fmt::Debug for KafkaSecurity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSecurity")
            .field("security_protocol", &self.security_protocol)
            .finish_non_exhaustive()
    }
}
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Sasl {
    pub mechanism: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub token_provider: Option<TokenProvider>,
    pub principal: Option<String>,
    pub keytab: Option<String>,
    pub service_name: Option<String>,
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize, Hash)]
#[serde(default, deny_unknown_fields)]
pub struct TokenProvider {
    pub kind: String,
    pub credential: Option<String>,
    pub tenant_id: Option<String>,
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub certificate_path: Option<String>,
    pub certificate_password: Option<String>,
    pub token_file_path: Option<String>,
    pub token: Option<String>,
    pub expires_at_ms: Option<i64>,
    pub token_url: Option<String>,
    pub scope: Option<String>,
    pub region: Option<String>,
}

impl KafkaSecurity {
    pub(crate) fn secrets(&mut self) -> Vec<&mut Option<String>> {
        let mut fields = vec![&mut self.connection_string, &mut self.pkcs12_password];
        let mut providers = vec![&mut self.azure_entra];
        if let Some(sasl) = &mut self.sasl {
            fields.push(&mut sasl.password);
            providers.push(&mut sasl.token_provider);
        }
        for provider in providers.into_iter().flatten() {
            fields.extend([
                &mut provider.token,
                &mut provider.client_secret,
                &mut provider.certificate_password,
            ]);
        }
        fields
    }
    pub(crate) fn transform(
        &mut self,
        f: impl Fn(&str) -> Result<String, ProfileError>,
    ) -> Result<(), ProfileError> {
        for value in self.secrets().into_iter().flatten() {
            *value = f(value)?;
        }
        Ok(())
    }
    pub(crate) fn mask(&mut self) -> bool {
        let mut any = false;
        for value in self.secrets().into_iter().flatten() {
            any = true;
            *value = REDACTED_SENTINEL.to_owned();
        }
        any
    }
    pub(crate) fn preserve(&mut self, old: &Self) {
        fn restore(new: &mut Option<String>, old: &Option<String>) {
            if new
                .as_deref()
                .is_none_or(|s| s.is_empty() || s == REDACTED_SENTINEL)
            {
                new.clone_from(old);
            }
        }
        fn provider(new: &mut Option<TokenProvider>, old: &Option<TokenProvider>) {
            if let (Some(n), Some(o)) = (new, old)
                && n.kind == o.kind
                && n.credential == o.credential
            {
                restore(&mut n.token, &o.token);
                restore(&mut n.client_secret, &o.client_secret);
                restore(&mut n.certificate_password, &o.certificate_password);
            }
        }
        if self.azure_entra.is_none() {
            restore(&mut self.connection_string, &old.connection_string);
        }
        restore(&mut self.pkcs12_password, &old.pkcs12_password);
        provider(&mut self.azure_entra, &old.azure_entra);
        if let (Some(n), Some(o)) = (&mut self.sasl, &old.sasl)
            && n.mechanism == o.mechanism
        {
            restore(&mut n.password, &o.password);
            provider(&mut n.token_provider, &o.token_provider);
        }
    }
    pub(crate) fn validate(&self, eventhub: bool) -> Result<(), ProfileError> {
        let invalid = |s: &str| ProfileError::Validation(s.to_owned());
        if eventhub {
            if self.namespace.as_deref().is_none_or(|s| {
                s.is_empty() || !s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            }) || self.connection_string.is_some() == self.azure_entra.is_some()
                || self.sasl.is_some()
                || self
                    .security_protocol
                    .as_deref()
                    .is_some_and(|v| v != "SASL_SSL")
            {
                return Err(invalid(
                    "eventhub requires namespace and exactly one of connection_string or azure_entra, with SASL_SSL",
                ));
            }
            return Ok(());
        }
        if self.connection_string.is_some()
            || self.azure_entra.is_some()
            || self.namespace.is_some()
        {
            return Err(invalid("Event Hubs credentials require protocol eventhub"));
        }
        let protocol = self.security_protocol.as_deref().unwrap_or("PLAINTEXT");
        if !matches!(
            protocol,
            "PLAINTEXT" | "SSL" | "SASL_PLAINTEXT" | "SASL_SSL"
        ) || protocol.starts_with("SASL_") != self.sasl.is_some()
        {
            return Err(invalid(
                "invalid Kafka security_protocol or missing SASL settings",
            ));
        }
        if let Some(sasl) = &self.sasl {
            match sasl.mechanism.as_str() {
                "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512"
                    if sasl.username.is_some() && sasl.password.is_some() => {}
                "OAUTHBEARER" if protocol == "SASL_SSL" && sasl.token_provider.is_some() => {}
                "GSSAPI" if protocol == "SASL_SSL" => {}
                _ => {
                    return Err(invalid(
                        "invalid Kafka SASL mechanism, credentials or transport",
                    ));
                }
            }
        }
        Ok(())
    }
}
