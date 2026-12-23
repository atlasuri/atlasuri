use crate::engine::state::VuStats;
use chrono::{DateTime, Utc};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::OnceLock;

/// Maximum distinct error groups tracked per run before folding overflow into `"Other errors"`.
pub const MAX_FAILURE_GROUPS: usize = 200;

/// Maximum sample VU IDs retained per [`FailureGroup`].
pub const MAX_SAMPLE_VU_IDS: usize = 10;

/// Maximum character length for a normalized failure signature or sample message.
pub const MAX_FAILURE_SIGNATURE_LEN: usize = 300;

/// Maximum number of top failure groups included in a top-level `RunState::Failed` headline.
pub const TOP_HEADLINE_GROUPS: usize = 3;

/// Hard character cap on the top-level `RunState::Failed` headline string.
pub const MAX_RUN_FAILED_HEADLINE_LEN: usize = 600;

/// Aggregated, deduplicated failure group stored in `RunSummary.failure_groups`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct FailureGroup {
    pub signature: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_name: Option<String>,
    pub count: usize,
    pub affected_vu_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sample_vu_ids: Vec<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_seen: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_message: Option<String>,
}

#[derive(Debug, Clone)]
struct FailureGroupAcc {
    count: usize,
    vu_ids: BTreeSet<u32>,
    extra_vu_count: usize,
    first_seen: Option<DateTime<Utc>>,
    last_seen: Option<DateTime<Utc>>,
    sample_message: Option<String>,
}

impl FailureGroupAcc {
    fn new(
        vu_id: Option<u32>,
        seen_at: Option<DateTime<Utc>>,
        sample_message: Option<String>,
    ) -> Self {
        let mut vu_ids = BTreeSet::new();
        if let Some(id) = vu_id {
            vu_ids.insert(id);
        }
        Self {
            count: 1,
            vu_ids,
            extra_vu_count: 0,
            first_seen: seen_at,
            last_seen: seen_at,
            sample_message,
        }
    }

    fn record(&mut self, vu_id: Option<u32>, seen_at: Option<DateTime<Utc>>) {
        self.count = self.count.saturating_add(1);
        if let Some(id) = vu_id {
            self.vu_ids.insert(id);
        }
        update_seen_window(&mut self.first_seen, &mut self.last_seen, seen_at);
    }
}

#[derive(Debug, Clone, Default)]
struct OverflowAcc {
    distinct_keys: HashSet<(Option<String>, String)>,
    extra_distinct_count: usize,
    count: usize,
    vu_ids: BTreeSet<u32>,
    extra_vu_count: usize,
    first_seen: Option<DateTime<Utc>>,
    last_seen: Option<DateTime<Utc>>,
    sample_message: Option<String>,
}

impl OverflowAcc {
    fn distinct_count(&self) -> usize {
        self.distinct_keys
            .len()
            .saturating_add(self.extra_distinct_count)
    }
}

/// Bounded streaming aggregator that normalizes error messages into deduplicated [`FailureGroup`]s.
#[derive(Debug, Clone, Default)]
pub struct FailureGroupAggregator {
    groups: HashMap<(Option<String>, String), FailureGroupAcc>,
    overflow: Option<OverflowAcc>,
}

impl FailureGroupAggregator {
    /// Records one failure occurrence into the bounded group table.
    pub fn record(
        &mut self,
        step_name: Option<&str>,
        raw_message: &str,
        vu_id: Option<u32>,
        seen_at: Option<DateTime<Utc>>,
    ) {
        let scrubbed_message = crate::profiles::redact_text_secrets(raw_message, &[]);
        let normalized_step = step_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let raw_line = first_non_empty_line(&scrubbed_message);
        let mut sig = normalize_failure_message(&scrubbed_message);
        if sig.is_empty() {
            sig = "Unknown error".to_string();
        }
        let sample = (!raw_line.is_empty() && raw_line != sig)
            .then(|| truncate_chars(&raw_line, MAX_FAILURE_SIGNATURE_LEN));
        let key = (normalized_step, sig);

        if let Some(existing) = self.groups.get_mut(&key) {
            existing.record(vu_id, seen_at);
            if existing.sample_message.is_none() {
                existing.sample_message = sample;
            }
            return;
        }

        if self.groups.len() < MAX_FAILURE_GROUPS {
            self.groups
                .insert(key, FailureGroupAcc::new(vu_id, seen_at, sample));
            return;
        }

        let overflow = self.overflow.get_or_insert_with(OverflowAcc::default);
        overflow.count = overflow.count.saturating_add(1);
        if overflow.distinct_keys.len() < MAX_FAILURE_GROUPS * 8 {
            overflow.distinct_keys.insert(key);
        } else {
            overflow.extra_distinct_count = overflow.extra_distinct_count.saturating_add(1);
        }
        if let Some(id) = vu_id {
            overflow.vu_ids.insert(id);
        }
        update_seen_window(&mut overflow.first_seen, &mut overflow.last_seen, seen_at);
        if overflow.sample_message.is_none() {
            overflow.sample_message = sample.or_else(|| {
                (!raw_line.is_empty()).then(|| truncate_chars(&raw_line, MAX_FAILURE_SIGNATURE_LEN))
            });
        }
    }

    /// Merges pre-aggregated [`FailureGroup`] slices (e.g. from worker shards or suite runs).
    pub fn merge_groups(&mut self, incoming: &[FailureGroup]) {
        for group in incoming {
            if group.count == 0 {
                continue;
            }
            if let Some(distinct) = parse_other_errors_distinct_count(&group.signature) {
                let overflow = self.overflow.get_or_insert_with(OverflowAcc::default);
                overflow.count = overflow.count.saturating_add(group.count);
                overflow.extra_distinct_count =
                    overflow.extra_distinct_count.saturating_add(distinct);
                for id in &group.sample_vu_ids {
                    overflow.vu_ids.insert(*id);
                }
                overflow.extra_vu_count = overflow.extra_vu_count.saturating_add(
                    group
                        .affected_vu_count
                        .saturating_sub(group.sample_vu_ids.len()),
                );
                update_seen_window(
                    &mut overflow.first_seen,
                    &mut overflow.last_seen,
                    group.first_seen,
                );
                update_seen_window(
                    &mut overflow.first_seen,
                    &mut overflow.last_seen,
                    group.last_seen,
                );
                if overflow.sample_message.is_none() {
                    overflow.sample_message = group.sample_message.clone();
                }
                continue;
            }

            let step = group
                .step_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let sig = if group.signature.trim().is_empty() {
                "Unknown error".to_string()
            } else {
                truncate_chars(group.signature.trim(), MAX_FAILURE_SIGNATURE_LEN)
            };
            let key = (step, sig);

            if let Some(existing) = self.groups.get_mut(&key) {
                merge_into_acc(existing, group);
            } else if self.groups.len() < MAX_FAILURE_GROUPS {
                let mut acc = FailureGroupAcc {
                    count: group.count,
                    vu_ids: group.sample_vu_ids.iter().copied().collect(),
                    extra_vu_count: group
                        .affected_vu_count
                        .saturating_sub(group.sample_vu_ids.len()),
                    first_seen: group.first_seen,
                    last_seen: group.last_seen,
                    sample_message: group.sample_message.clone(),
                };
                update_seen_window(&mut acc.first_seen, &mut acc.last_seen, group.last_seen);
                self.groups.insert(key, acc);
            } else {
                let overflow = self.overflow.get_or_insert_with(OverflowAcc::default);
                overflow.count = overflow.count.saturating_add(group.count);
                if overflow.distinct_keys.len() < MAX_FAILURE_GROUPS * 8 {
                    overflow.distinct_keys.insert(key);
                } else {
                    overflow.extra_distinct_count = overflow.extra_distinct_count.saturating_add(1);
                }
                for id in &group.sample_vu_ids {
                    overflow.vu_ids.insert(*id);
                }
                overflow.extra_vu_count = overflow.extra_vu_count.saturating_add(
                    group
                        .affected_vu_count
                        .saturating_sub(group.sample_vu_ids.len()),
                );
                update_seen_window(
                    &mut overflow.first_seen,
                    &mut overflow.last_seen,
                    group.first_seen,
                );
                update_seen_window(
                    &mut overflow.first_seen,
                    &mut overflow.last_seen,
                    group.last_seen,
                );
                if overflow.sample_message.is_none() {
                    overflow.sample_message = group.sample_message.clone();
                }
            }
        }
    }

    /// Exports groups sorted by descending count, descending affected VUs, and signature.
    #[must_use]
    pub fn to_groups(&self) -> Vec<FailureGroup> {
        let mut out: Vec<FailureGroup> = self
            .groups
            .iter()
            .map(|((step_name, signature), acc)| {
                let sample_vu_ids: Vec<u32> =
                    acc.vu_ids.iter().copied().take(MAX_SAMPLE_VU_IDS).collect();
                let affected_vu_count = acc.vu_ids.len().saturating_add(acc.extra_vu_count);
                FailureGroup {
                    signature: signature.clone(),
                    step_name: step_name.clone(),
                    count: acc.count,
                    affected_vu_count,
                    sample_vu_ids,
                    first_seen: acc.first_seen,
                    last_seen: acc.last_seen,
                    sample_message: acc.sample_message.clone(),
                }
            })
            .collect();

        out.sort_by(|a, b| {
            b.count
                .cmp(&a.count)
                .then_with(|| b.affected_vu_count.cmp(&a.affected_vu_count))
                .then_with(|| a.signature.cmp(&b.signature))
                .then_with(|| a.step_name.cmp(&b.step_name))
        });

        if let Some(overflow) = &self.overflow
            && overflow.count > 0
        {
            let sample_vu_ids: Vec<u32> = overflow
                .vu_ids
                .iter()
                .copied()
                .take(MAX_SAMPLE_VU_IDS)
                .collect();
            let affected_vu_count = overflow
                .vu_ids
                .len()
                .saturating_add(overflow.extra_vu_count);
            out.push(FailureGroup {
                signature: format!(
                    "Other errors ({} distinct)",
                    overflow.distinct_count().max(1)
                ),
                step_name: None,
                count: overflow.count,
                affected_vu_count,
                sample_vu_ids,
                first_seen: overflow.first_seen,
                last_seen: overflow.last_seen,
                sample_message: overflow.sample_message.clone(),
            });
        }

        out
    }
}

fn merge_into_acc(existing: &mut FailureGroupAcc, group: &FailureGroup) {
    existing.count = existing.count.saturating_add(group.count);
    for id in &group.sample_vu_ids {
        existing.vu_ids.insert(*id);
    }
    existing.extra_vu_count = existing.extra_vu_count.saturating_add(
        group
            .affected_vu_count
            .saturating_sub(group.sample_vu_ids.len()),
    );
    update_seen_window(
        &mut existing.first_seen,
        &mut existing.last_seen,
        group.first_seen,
    );
    update_seen_window(
        &mut existing.first_seen,
        &mut existing.last_seen,
        group.last_seen,
    );
    if existing.sample_message.is_none() {
        existing.sample_message = group.sample_message.clone();
    }
}

fn update_seen_window(
    first_seen: &mut Option<DateTime<Utc>>,
    last_seen: &mut Option<DateTime<Utc>>,
    seen_at: Option<DateTime<Utc>>,
) {
    let Some(ts) = seen_at else {
        return;
    };
    *first_seen = Some(match *first_seen {
        Some(prev) => prev.min(ts),
        None => ts,
    });
    *last_seen = Some(match *last_seen {
        Some(prev) => prev.max(ts),
        None => ts,
    });
}

fn parse_other_errors_distinct_count(sig: &str) -> Option<usize> {
    let rest = sig.strip_prefix("Other errors (")?;
    let num_part = rest.strip_suffix(" distinct)")?;
    num_part.trim().parse::<usize>().ok()
}

/// Normalizes an error string by stripping volatile per-VU, iteration, task, UUID,
/// port, and long hex request tokens while keeping status codes and step/rule names.
#[must_use]
#[hotpath::measure]
pub fn normalize_failure_message(raw: &str) -> String {
    static MULTI_ITER_RE: OnceLock<Regex> = OnceLock::new();
    static MULTI_ITER_EMPTY_RE: OnceLock<Regex> = OnceLock::new();
    static VU_ITER_PREFIX_RE: OnceLock<Regex> = OnceLock::new();
    static VU_STEP_PREFIX_RE: OnceLock<Regex> = OnceLock::new();
    static VU_ACTION_PREFIX_RE: OnceLock<Regex> = OnceLock::new();
    static TOKIO_TASK_RE: OnceLock<Regex> = OnceLock::new();
    static UUID_RE: OnceLock<Regex> = OnceLock::new();
    static IPV4_PORT_RE: OnceLock<Regex> = OnceLock::new();
    static IPV6_PORT_RE: OnceLock<Regex> = OnceLock::new();
    static HEX_RE: OnceLock<Regex> = OnceLock::new();
    static INLINE_VU_RE: OnceLock<Regex> = OnceLock::new();
    static INLINE_VU_KEY_RE: OnceLock<Regex> = OnceLock::new();
    static INLINE_ITER_RE: OnceLock<Regex> = OnceLock::new();
    static WS_RE: OnceLock<Regex> = OnceLock::new();

    let multi_iter_re = MULTI_ITER_RE.get_or_init(|| {
        Regex::new(
            r"(?i)^VU\s+\d+\s+recorded\s+\d+\s+unrecovered step failure\(s\)\s+across\s+\d+\s+iteration\(s\);\s*last:\s*(.+)$",
        )
        .expect("valid MULTI_ITER_RE")
    });
    let multi_iter_empty_re = MULTI_ITER_EMPTY_RE.get_or_init(|| {
        Regex::new(
            r"(?i)^VU\s+\d+\s+recorded\s+\d+\s+unrecovered step failure\(s\)\s+across\s+\d+\s+iteration\(s\);?\s*(?:last:\s*)?$",
        )
        .expect("valid MULTI_ITER_EMPTY_RE")
    });
    let vu_iter_prefix_re = VU_ITER_PREFIX_RE.get_or_init(|| {
        Regex::new(r"(?i)^VU\s+\d+\s+iter\s+\d+\s+").expect("valid VU_ITER_PREFIX_RE")
    });
    let vu_step_prefix_re = VU_STEP_PREFIX_RE.get_or_init(|| {
        Regex::new(r"(?i)^VU\s+\d+\s+(step\s+')").expect("valid VU_STEP_PREFIX_RE")
    });
    let vu_action_prefix_re = VU_ACTION_PREFIX_RE.get_or_init(|| {
        Regex::new(r"(?i)^VU\s+\d+\s+(timed out|failed)\b").expect("valid VU_ACTION_PREFIX_RE")
    });
    let tokio_task_re = TOKIO_TASK_RE.get_or_init(|| {
        Regex::new(r"\btask\s+\d+\s+(panicked|was cancelled)\b").expect("valid TOKIO_TASK_RE")
    });
    let uuid_re = UUID_RE.get_or_init(|| {
        Regex::new(
            r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b",
        )
        .expect("valid UUID_RE")
    });
    let ipv4_port_re = IPV4_PORT_RE.get_or_init(|| {
        Regex::new(r"\b(\d{1,3}(?:\.\d{1,3}){3}):\d{2,5}\b").expect("valid IPV4_PORT_RE")
    });
    let ipv6_port_re = IPV6_PORT_RE
        .get_or_init(|| Regex::new(r"(\[[0-9a-fA-F:]+\]):\d{2,5}\b").expect("valid IPV6_PORT_RE"));
    let hex_re =
        HEX_RE.get_or_init(|| Regex::new(r"\b(?:0x)?[0-9a-fA-F]{16,}\b").expect("valid HEX_RE"));
    let inline_vu_re =
        INLINE_VU_RE.get_or_init(|| Regex::new(r"\bVU\s+\d+\b").expect("valid INLINE_VU_RE"));
    let inline_vu_key_re = INLINE_VU_KEY_RE
        .get_or_init(|| Regex::new(r"\bvu_id([=:])\s*\d+\b").expect("valid INLINE_VU_KEY_RE"));
    let inline_iter_re = INLINE_ITER_RE
        .get_or_init(|| Regex::new(r"\b(?:iter|iteration)\s+\d+\b").expect("valid INLINE_ITER_RE"));
    let ws_re = WS_RE.get_or_init(|| Regex::new(r"\s+").expect("valid WS_RE"));

    let mut s = first_non_empty_line(raw);
    if s.is_empty() {
        return String::new();
    }

    if let Some(caps) = multi_iter_re.captures(&s) {
        s = caps.get(1).map_or("", |m| m.as_str()).trim().to_string();
    } else if multi_iter_empty_re.is_match(&s) {
        s = "VU recorded unrecovered step failures".to_string();
    }

    s = vu_iter_prefix_re.replace(&s, "").into_owned();
    s = vu_step_prefix_re.replace(&s, "$1").into_owned();
    s = vu_action_prefix_re.replace(&s, "VU $1").into_owned();
    s = tokio_task_re.replace_all(&s, "task <id> $1").into_owned();
    s = uuid_re.replace_all(&s, "<uuid>").into_owned();
    s = ipv4_port_re.replace_all(&s, "$1:<port>").into_owned();
    s = ipv6_port_re.replace_all(&s, "$1:<port>").into_owned();
    s = hex_re
        .replace_all(&s, |caps: &regex::Captures<'_>| {
            let m = caps.get(0).map_or("", |g| g.as_str());
            if m.bytes().any(|b| b.is_ascii_digit()) {
                "<hex>".to_string()
            } else {
                m.to_string()
            }
        })
        .into_owned();
    s = inline_vu_re.replace_all(&s, "VU <id>").into_owned();
    s = inline_vu_key_re.replace_all(&s, "vu_id$1<id>").into_owned();
    s = inline_iter_re
        .replace_all(&s, |caps: &regex::Captures<'_>| {
            let m = caps.get(0).map_or("", |g| g.as_str());
            if m.to_ascii_lowercase().starts_with("iteration") {
                "iteration <n>".to_string()
            } else {
                "iter <n>".to_string()
            }
        })
        .into_owned();
    s = ws_re.replace_all(&s, " ").trim().to_string();

    truncate_chars(&s, MAX_FAILURE_SIGNATURE_LEN)
}

/// Formats an unsigned integer with ASCII comma thousands separators (e.g., `94,120`).
#[must_use]
pub fn format_with_commas(n: usize) -> String {
    let raw = n.to_string();
    let len = raw.len();
    if len <= 3 {
        return raw;
    }
    let mut out = String::with_capacity(len + (len - 1) / 3);
    for (idx, ch) in raw.chars().enumerate() {
        if idx > 0 && (len - idx).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

/// Formats a concise, single-line `RunState::Failed` headline containing pass/fail counts
/// and the top unique failure groups without overflowing the UI header.
#[must_use]
#[hotpath::measure]
pub fn format_run_failed_headline(
    vu_stats: &[VuStats],
    passed_steps: usize,
    total_steps: usize,
    priority_messages: &[String],
    groups: &[FailureGroup],
) -> String {
    let total_vus = vu_stats.len();
    let failed_vus = vu_stats
        .iter()
        .filter(|v| v.state == "Failed" || v.state == "TimedOut")
        .count();

    let counts_prefix = if total_vus > 0 {
        if total_steps > 0 {
            format!(
                "{}/{} VUs failed ({}/{} steps passed)",
                format_with_commas(failed_vus),
                format_with_commas(total_vus),
                format_with_commas(passed_steps),
                format_with_commas(total_steps)
            )
        } else {
            format!(
                "{}/{} VUs failed",
                format_with_commas(failed_vus),
                format_with_commas(total_vus)
            )
        }
    } else {
        String::new()
    };

    let mut shown_items: Vec<String> = Vec::new();
    let mut seen_priority_norms: HashSet<String> = HashSet::new();

    for msg in priority_messages {
        let single_line = collapse_single_line(msg);
        if single_line.is_empty() {
            continue;
        }
        let norm = normalize_failure_message(&single_line);
        if !seen_priority_norms.insert(norm) {
            continue;
        }
        shown_items.push(truncate_chars(&single_line, MAX_FAILURE_SIGNATURE_LEN));
        if shown_items.len() == TOP_HEADLINE_GROUPS {
            break;
        }
    }

    let mut total_unique_groups = seen_priority_norms.len();
    for group in groups {
        let sig_norm = normalize_failure_message(&group.signature);
        if seen_priority_norms.contains(&sig_norm) {
            continue;
        }
        total_unique_groups += 1;
        if shown_items.len() < TOP_HEADLINE_GROUPS {
            shown_items.push(format_group_headline_item(group));
        }
    }

    let remaining = total_unique_groups.saturating_sub(shown_items.len());
    let mut items_str = shown_items.join("; ");
    if remaining > 0 {
        if !items_str.is_empty() {
            items_str.push_str("; ");
        }
        items_str.push_str(&format!("+{remaining} more error group(s)"));
    }

    let combined = match (counts_prefix.is_empty(), items_str.is_empty()) {
        (false, false) => format!("{counts_prefix} — {items_str}"),
        (false, true) => counts_prefix,
        (true, false) => items_str,
        (true, true) => "Run failed".to_string(),
    };

    sanitize_single_line_headline(&combined)
}

/// Ensures any pre-flight or standalone `RunState::Failed` reason stays single-line and bounded.
#[must_use]
pub fn sanitize_single_line_headline(raw: &str) -> String {
    let single = collapse_single_line(raw);
    if single.is_empty() {
        return "Run failed".to_string();
    }
    truncate_chars(&single, MAX_RUN_FAILED_HEADLINE_LEN)
}

fn format_group_headline_item(group: &FailureGroup) -> String {
    let label = match group
        .step_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(step) if !group.signature.contains(step) => format!("[{step}] {}", group.signature),
        _ => group.signature.clone(),
    };
    if group.count > 1 && group.affected_vu_count > 0 {
        format!(
            "{label} ({}x, {} VUs)",
            format_with_commas(group.count),
            format_with_commas(group.affected_vu_count)
        )
    } else if group.count > 1 {
        format!("{label} ({}x)", format_with_commas(group.count))
    } else {
        label
    }
}

fn first_non_empty_line(raw: &str) -> String {
    raw.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("")
        .to_string()
}

fn collapse_single_line(raw: &str) -> String {
    raw.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if max_chars <= 3 {
        return s.chars().take(max_chars).collect();
    }
    let char_count = s.chars().count();
    if char_count <= max_chars {
        return s.to_string();
    }
    let prefix: String = s.chars().take(max_chars - 3).collect();
    format!("{}...", prefix.trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn test_normalization_strips_volatile_tokens_and_preserves_diagnostics() {
        let mut agg = FailureGroupAggregator::default();
        let t0 = Utc.with_ymd_and_hms(2026, 12, 15, 10, 0, 0).unwrap();
        let t1 = Utc.with_ymd_and_hms(2026, 12, 15, 10, 0, 5).unwrap();

        let err_a = "VU 12 iter 4 step 'checkout' failed: HTTP 503 Service Unavailable from 127.0.0.1:54321 req=550e8400-e29b-41d4-a716-446655440000 trace=0xdeadbeefcafebabe01";
        let err_b = "VU 47 iter 19 step 'checkout' failed: HTTP 503 Service Unavailable from 127.0.0.1:59876 req=11111111-2222-3333-4444-555555555555 trace=0x1234567890abcdef";
        agg.record(Some("checkout"), err_a, Some(12), Some(t0));
        agg.record(Some("checkout"), err_b, Some(47), Some(t1));

        // Multi-iteration wrapper unwrapping
        let err_c = "VU 99 recorded 2 unrecovered step failure(s) across 5 iteration(s); last: step 'checkout' failed: HTTP 503 Service Unavailable from [::1]:49152 req=99999999-aaaa-bbbb-cccc-dddddddddddd trace=abcdef1234567890";
        agg.record(Some("checkout"), err_c, Some(99), Some(t1));

        let groups = agg.to_groups();
        // Two groups because IPv4 vs [::1] host differs cleanly while ports/UUIDs/hex normalized.
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].count, 2);
        assert_eq!(groups[0].affected_vu_count, 2);
        assert_eq!(groups[0].sample_vu_ids, vec![12, 47]);
        assert!(groups[0].signature.contains("HTTP 503 Service Unavailable"));
        assert!(groups[0].signature.contains("127.0.0.1:<port>"));
        assert!(groups[0].signature.contains("<uuid>"));
        assert!(groups[0].signature.contains("<hex>"));
        assert_eq!(groups[0].first_seen, Some(t0));
        assert_eq!(groups[0].last_seen, Some(t1));
        assert_eq!(groups[1].count, 1);
        assert!(groups[1].signature.contains("[::1]:<port>"));

        // Plain English 16+ char words must NOT become <hex>, and recorded X/Y iterations must remain intact.
        let preserved = normalize_failure_message(
            "recorded 2/5 failed iteration(s): headers.Authorization (${MISSING_AUTH_TOKEN}) internationalizations fail",
        );
        assert!(preserved.contains("recorded 2/5 failed iteration(s)"));
        assert!(preserved.contains("headers.Authorization (${MISSING_AUTH_TOKEN})"));
        assert!(preserved.contains("internationalizations"));

        let tokio_panic = normalize_failure_message(
            "VU task panicked: task 482 panicked at src/engine/ldap.rs:112",
        );
        assert_eq!(
            tokio_panic,
            "VU task panicked: task <id> panicked at src/engine/ldap.rs:112"
        );
    }

    #[test]
    fn test_cardinality_cap_folds_overflow_into_other_errors() {
        let mut agg = FailureGroupAggregator::default();
        for i in 0..250usize {
            agg.record(
                Some("step_x"),
                &format!("Synthetic error code E{i:04}"),
                Some((i % 25) as u32),
                None,
            );
        }

        let groups = agg.to_groups();
        assert_eq!(groups.len(), MAX_FAILURE_GROUPS + 1);
        let overflow = groups.last().expect("overflow bucket expected");
        assert_eq!(overflow.signature, "Other errors (50 distinct)");
        assert_eq!(overflow.count, 50);
    }

    #[test]
    fn test_merge_groups_across_disjoint_shards() {
        let mut shard_a = FailureGroupAggregator::default();
        let mut shard_b = FailureGroupAggregator::default();
        for vu in 0..20u32 {
            shard_a.record(Some("pay"), "HTTP 502 Bad Gateway", Some(vu), None);
        }
        for vu in 20..35u32 {
            shard_b.record(Some("pay"), "HTTP 502 Bad Gateway", Some(vu), None);
        }

        let mut merged = FailureGroupAggregator::default();
        merged.merge_groups(&shard_a.to_groups());
        merged.merge_groups(&shard_b.to_groups());
        let groups = merged.to_groups();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].count, 35);
        assert_eq!(groups[0].affected_vu_count, 35);
        assert_eq!(groups[0].sample_vu_ids.len(), MAX_SAMPLE_VU_IDS);
    }

    #[test]
    fn test_format_run_failed_headline_is_single_line_and_capped() {
        let now = Utc::now();
        let mut vu_stats = Vec::new();
        for vu_id in 0..100u32 {
            vu_stats.push(VuStats {
                vu_id,
                state: if vu_id < 18 { "Completed" } else { "Failed" }.to_string(),
                started_at: now,
                completed_at: Some(now),
                elapsed_ms: 100,
                steps_passed: 10,
                steps_failed: if vu_id < 18 { 0 } else { 1 },
                avg_latency_ms: 5.0,
            });
        }

        let groups = vec![
            FailureGroup {
                signature: "HTTP 503 Service Unavailable".to_string(),
                step_name: Some("checkout".to_string()),
                count: 600,
                affected_vu_count: 60,
                sample_vu_ids: vec![18, 19],
                first_seen: Some(now),
                last_seen: Some(now),
                sample_message: None,
            },
            FailureGroup {
                signature: "HTTP 500 Internal Server Error".to_string(),
                step_name: Some("pay".to_string()),
                count: 200,
                affected_vu_count: 20,
                sample_vu_ids: vec![78],
                first_seen: Some(now),
                last_seen: Some(now),
                sample_message: None,
            },
            FailureGroup {
                signature: "Connection reset by peer".to_string(),
                step_name: Some("login".to_string()),
                count: 80,
                affected_vu_count: 10,
                sample_vu_ids: vec![90],
                first_seen: Some(now),
                last_seen: Some(now),
                sample_message: None,
            },
            FailureGroup {
                signature: "Timeout after 5000ms".to_string(),
                step_name: Some("confirm".to_string()),
                count: 20,
                affected_vu_count: 5,
                sample_vu_ids: vec![95],
                first_seen: Some(now),
                last_seen: Some(now),
                sample_message: None,
            },
        ];

        let headline = format_run_failed_headline(
            &vu_stats,
            94_120,
            95_000,
            &[
                "Business rule 'error_budget' failed: actual=0.0500 <= threshold=0.0100"
                    .to_string(),
            ],
            &groups,
        );
        assert!(!headline.contains('\n'));
        assert!(headline.chars().count() <= MAX_RUN_FAILED_HEADLINE_LEN);
        assert!(headline.contains("82/100 VUs failed (94,120/95,000 steps passed)"));
        assert!(headline.contains("Business rule 'error_budget' failed"));
        assert!(headline.contains("+2 more error group(s)"));
    }
}
