//! Recursive-descent parser and evaluator for compound eDSL `validate` and boolean metric rules.

use crate::engine::config::parse_duration;
use regex::RegexBuilder;

/// Maximum compiled regex size (1 MiB) to guard against oversized patterns.
const MAX_REGEX_SIZE_BYTES: usize = 1 << 20;

/// Typed resolution outcome for the left-hand side of a rule expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedLhs {
    /// Key/path is completely absent from response and context.
    Missing,
    /// Key exists with explicit JSON `null`.
    Null,
    /// Key exists with a scalar or serialized value.
    Value(String),
}

/// Comparison operators supported inside atomic rule predicates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
    Contains,
    NotContains,
    In,
    NotIn,
    RegexMatch,
    RegexNotMatch,
}

/// Single element inside an `in [...]` or `!in [...]` list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListItem {
    Null,
    Literal(String),
}

/// Parsed right-hand side of a comparison predicate.
#[derive(Debug, Clone)]
pub enum RhsSpec {
    /// Unquoted `null` literal.
    Null,
    /// Scalar value (quoted string, number, bool, or duration).
    Literal(String),
    /// List of items for `in` / `!in`.
    List(Vec<ListItem>),
    /// Regex pattern (with optional flags like `i`, `m`, `s`, `u`, `x`) and optional pre-compiled matcher.
    Regex {
        pattern: String,
        flags: String,
        compiled: Option<regex::Regex>,
    },
}

/// Parsed boolean validation AST.
#[derive(Debug, Clone)]
pub enum RuleExpr {
    Or(Vec<RuleExpr>),
    And(Vec<RuleExpr>),
    Not(Box<RuleExpr>),
    Exists(String),
    Compare {
        lhs: String,
        op: CompareOp,
        rhs: RhsSpec,
    },
    BareBool(String),
}

/// Detailed result of evaluating a [`RuleExpr`], including the failing path and observed value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleEvalOutcome {
    pub passed: bool,
    pub target_path: Option<String>,
    pub observed: Option<ResolvedLhs>,
}

/// Returns the primary path referenced by a [`RuleExpr`] for diagnostic reporting.
#[must_use]
pub fn primary_target_path(expr: &RuleExpr) -> Option<String> {
    match expr {
        RuleExpr::Compare { lhs, .. } | RuleExpr::Exists(lhs) => Some(lhs.clone()),
        RuleExpr::BareBool(lhs) => (!matches!(lhs.as_str(), "true" | "false")).then(|| lhs.clone()),
        RuleExpr::Not(inner) => primary_target_path(inner),
        RuleExpr::And(parts) | RuleExpr::Or(parts) => parts.iter().find_map(primary_target_path),
    }
}

/// Validates syntax and compiles static regex literals for a `validate` rule at compile time.
///
/// # Errors
/// Returns a descriptive error string when parentheses/quotes/delimiters are unbalanced,
/// operators are malformed, or a static regex fails to compile.
pub fn validate_rule_syntax(rule: &str) -> Result<(), String> {
    parse_validate_rule(rule, true).map(|_| ())
}

/// Parses a `validate` rule expression into a [`RuleExpr`] AST.
///
/// When `compile_static_regex` is `true`, regex literals that do not contain `${...}` templates
/// are compiled eagerly during parsing.
///
/// # Errors
/// Returns an error if the expression is empty, malformed, or contains an invalid static regex.
#[hotpath::measure]
pub fn parse_validate_rule(input: &str, compile_static_regex: bool) -> Result<RuleExpr, String> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err("Validation rule must not be empty".to_string());
    }
    validate_balanced_delimiters(trimmed)?;
    parse_or(trimmed, compile_static_regex)
}

/// Evaluates a parsed [`RuleExpr`] using `resolve` for LHS path lookups.
///
/// # Errors
/// Returns an error if a dynamically interpolated regex fails to compile.
pub fn evaluate_expr<F>(expr: &RuleExpr, resolve: &F) -> Result<bool, String>
where
    F: Fn(&str) -> ResolvedLhs,
{
    evaluate_expr_with_detail(expr, resolve).map(|outcome| outcome.passed)
}

/// Evaluates a parsed [`RuleExpr`] and returns the failing target path and observed value if it fails.
///
/// # Errors
/// Returns an error if a dynamically interpolated regex fails to compile.
#[hotpath::measure]
pub fn evaluate_expr_with_detail<F>(expr: &RuleExpr, resolve: &F) -> Result<RuleEvalOutcome, String>
where
    F: Fn(&str) -> ResolvedLhs,
{
    match expr {
        RuleExpr::Or(parts) => {
            let mut first_detail: Option<RuleEvalOutcome> = None;
            for part in parts {
                let outcome = evaluate_expr_with_detail(part, resolve)?;
                if outcome.passed {
                    return Ok(RuleEvalOutcome {
                        passed: true,
                        target_path: None,
                        observed: None,
                    });
                }
                if first_detail.is_none()
                    || (first_detail
                        .as_ref()
                        .is_some_and(|d| d.target_path.is_none())
                        && outcome.target_path.is_some())
                {
                    first_detail = Some(outcome);
                }
            }
            Ok(first_detail.unwrap_or(RuleEvalOutcome {
                passed: false,
                target_path: None,
                observed: None,
            }))
        }
        RuleExpr::And(parts) => {
            for part in parts {
                let outcome = evaluate_expr_with_detail(part, resolve)?;
                if !outcome.passed {
                    return Ok(outcome);
                }
            }
            Ok(RuleEvalOutcome {
                passed: true,
                target_path: None,
                observed: None,
            })
        }
        RuleExpr::Not(inner) => {
            let inner_outcome = evaluate_expr_with_detail(inner, resolve)?;
            if !inner_outcome.passed {
                return Ok(RuleEvalOutcome {
                    passed: true,
                    target_path: None,
                    observed: None,
                });
            }
            let target_path = primary_target_path(inner);
            let observed = target_path.as_deref().map(resolve);
            Ok(RuleEvalOutcome {
                passed: false,
                target_path,
                observed,
            })
        }
        RuleExpr::Exists(lhs) => {
            let obs = resolve(lhs);
            let passed = matches!(obs, ResolvedLhs::Null | ResolvedLhs::Value(_));
            Ok(if passed {
                RuleEvalOutcome {
                    passed: true,
                    target_path: None,
                    observed: None,
                }
            } else {
                RuleEvalOutcome {
                    passed: false,
                    target_path: Some(lhs.clone()),
                    observed: Some(obs),
                }
            })
        }
        RuleExpr::BareBool(lhs) => match lhs.as_str() {
            "true" => Ok(RuleEvalOutcome {
                passed: true,
                target_path: None,
                observed: None,
            }),
            "false" => Ok(RuleEvalOutcome {
                passed: false,
                target_path: None,
                observed: Some(ResolvedLhs::Value("false".to_string())),
            }),
            _ => {
                let obs = resolve(lhs);
                let passed =
                    matches!(&obs, ResolvedLhs::Value(val) if val.eq_ignore_ascii_case("true"));
                Ok(if passed {
                    RuleEvalOutcome {
                        passed: true,
                        target_path: None,
                        observed: None,
                    }
                } else {
                    RuleEvalOutcome {
                        passed: false,
                        target_path: Some(lhs.clone()),
                        observed: Some(obs),
                    }
                })
            }
        },
        RuleExpr::Compare { lhs, op, rhs } => {
            let (passed, obs) = eval_compare_with_observed(lhs, *op, rhs, resolve)?;
            Ok(if passed {
                RuleEvalOutcome {
                    passed: true,
                    target_path: None,
                    observed: None,
                }
            } else {
                RuleEvalOutcome {
                    passed: false,
                    target_path: Some(lhs.clone()),
                    observed: Some(obs),
                }
            })
        }
    }
}

/// Returns `true` if `rule` references a response status field outside literals.
#[must_use]
pub fn rule_mentions_response_status(rule: &str) -> bool {
    let mut i = 0;
    while i < rule.len() {
        if let Some(next_i) = skip_non_code_span(rule, i) {
            i = next_i;
            continue;
        }
        let slice = &rule[i..];
        let prev_ok = i == 0 || !rule[..i].chars().next_back().is_some_and(is_ident_char);
        if prev_ok
            && (starts_with_token(slice, "response.status_code")
                || starts_with_token(slice, "response.status")
                || starts_with_token(slice, "response.ok"))
        {
            return true;
        }
        i += rule[i..].chars().next().map_or(1, char::len_utf8);
    }
    false
}

/// Returns `true` if `expr` contains boolean/comparison/regex/existence operators outside literals.
#[must_use]
pub fn is_boolean_metric_expr(expr: &str) -> bool {
    let trimmed = expr.trim();
    if trimmed.starts_with('!') {
        return true;
    }
    let mut i = 0;
    while i < trimmed.len() {
        if let Some(next_i) = skip_non_code_span(trimmed, i) {
            i = next_i;
            continue;
        }
        let slice = &trimmed[i..];
        for op in [
            "&&",
            "||",
            "==",
            "!=",
            ">=",
            "<=",
            "=~",
            "!~",
            ">",
            "<",
            " !contains ",
            " contains ",
            " !in ",
            " in ",
        ] {
            if slice.starts_with(op) {
                return true;
            }
        }
        if slice == " !exists" || slice == " exists" {
            return true;
        }
        i += trimmed[i..].chars().next().map_or(1, char::len_utf8);
    }
    false
}

fn eval_compare_with_observed<F>(
    lhs_path: &str,
    op: CompareOp,
    rhs: &RhsSpec,
    resolve: &F,
) -> Result<(bool, ResolvedLhs), String>
where
    F: Fn(&str) -> ResolvedLhs,
{
    // Compile dynamic regex eagerly so malformed regex fails loudly regardless of LHS presence.
    if let (
        CompareOp::RegexMatch | CompareOp::RegexNotMatch,
        RhsSpec::Regex {
            pattern,
            flags,
            compiled,
        },
    ) = (op, rhs)
    {
        let re = match compiled {
            Some(c) => c.clone(),
            None => compile_regex(pattern, flags)?,
        };
        let lhs = resolve(lhs_path);
        let matched = match &lhs {
            ResolvedLhs::Value(val) => {
                let m = re.is_match(val);
                if op == CompareOp::RegexMatch { m } else { !m }
            }
            ResolvedLhs::Missing | ResolvedLhs::Null => false,
        };
        return Ok((matched, lhs));
    }

    let lhs = resolve(lhs_path);

    let passed = match (op, rhs) {
        (CompareOp::Eq, RhsSpec::Null) => {
            matches!(&lhs, ResolvedLhs::Null | ResolvedLhs::Missing)
        }
        (CompareOp::Ne, RhsSpec::Null) => matches!(&lhs, ResolvedLhs::Value(_)),
        (CompareOp::Eq, RhsSpec::Literal(right)) => match &lhs {
            ResolvedLhs::Value(left) => left == right,
            ResolvedLhs::Null | ResolvedLhs::Missing => false,
        },
        (CompareOp::Ne, RhsSpec::Literal(right)) => match &lhs {
            ResolvedLhs::Value(left) => left != right,
            ResolvedLhs::Null => true,
            ResolvedLhs::Missing => false,
        },
        (CompareOp::Contains, RhsSpec::Literal(right)) => match &lhs {
            ResolvedLhs::Value(left) => left.contains(right.as_str()),
            ResolvedLhs::Null | ResolvedLhs::Missing => false,
        },
        (CompareOp::NotContains, RhsSpec::Literal(right)) => match &lhs {
            ResolvedLhs::Value(left) => !left.contains(right.as_str()),
            ResolvedLhs::Null | ResolvedLhs::Missing => false,
        },
        (CompareOp::In | CompareOp::NotIn, RhsSpec::List(items)) => {
            let has_null = items.iter().any(|it| matches!(it, ListItem::Null));
            match &lhs {
                ResolvedLhs::Value(left) => {
                    let matched = items
                        .iter()
                        .any(|it| matches!(it, ListItem::Literal(cand) if cand == left));
                    if op == CompareOp::In {
                        matched
                    } else {
                        !matched
                    }
                }
                ResolvedLhs::Null => {
                    if op == CompareOp::In {
                        has_null
                    } else {
                        !has_null
                    }
                }
                ResolvedLhs::Missing => {
                    if op == CompareOp::In {
                        has_null
                    } else {
                        false
                    }
                }
            }
        }
        (
            CompareOp::Gt | CompareOp::Ge | CompareOp::Lt | CompareOp::Le,
            RhsSpec::Literal(right),
        ) => match &lhs {
            ResolvedLhs::Value(left) => {
                let left_num = parse_numeric_or_duration_ms(left);
                let right_num = parse_numeric_or_duration_ms(right);
                match (left_num, right_num) {
                    (Some(l), Some(r)) => match op {
                        CompareOp::Gt => l > r,
                        CompareOp::Ge => l >= r,
                        CompareOp::Lt => l < r,
                        CompareOp::Le => l <= r,
                        _ => false,
                    },
                    _ => false,
                }
            }
            ResolvedLhs::Null | ResolvedLhs::Missing => false,
        },
        _ => {
            return Err(format!(
                "Unsupported operator/operand combination for '{lhs_path}'"
            ));
        }
    };
    Ok((passed, lhs))
}

fn parse_or(input: &str, compile_static_regex: bool) -> Result<RuleExpr, String> {
    let parts = split_top_level_logical(input, "||")?;
    if parts.len() == 1 {
        return parse_and(parts[0], compile_static_regex);
    }
    let mut nodes = Vec::with_capacity(parts.len());
    for part in parts {
        nodes.push(parse_and(part, compile_static_regex)?);
    }
    Ok(RuleExpr::Or(nodes))
}

fn parse_and(input: &str, compile_static_regex: bool) -> Result<RuleExpr, String> {
    let parts = split_top_level_logical(input, "&&")?;
    if parts.len() == 1 {
        return parse_unary(parts[0], compile_static_regex);
    }
    let mut nodes = Vec::with_capacity(parts.len());
    for part in parts {
        nodes.push(parse_unary(part, compile_static_regex)?);
    }
    Ok(RuleExpr::And(nodes))
}

fn parse_unary(input: &str, compile_static_regex: bool) -> Result<RuleExpr, String> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err("Unexpected empty subexpression".to_string());
    }

    if let Some(rest) = trimmed.strip_prefix('!') {
        let rest_trimmed = rest.trim_start();
        if rest_trimmed.is_empty() {
            return Err("Unary '!' operator missing operand".to_string());
        }
        if rest.starts_with('=') || rest.starts_with('~') {
            return Err(format!("Unexpected operator prefix in '{trimmed}'"));
        }
        let inner = parse_unary(rest_trimmed, compile_static_regex)?;
        return Ok(RuleExpr::Not(Box::new(inner)));
    }

    if let Some(inner) = strip_outer_parens(trimmed) {
        if inner.trim().is_empty() {
            return Err("Empty parentheses '()' in validation expression".to_string());
        }
        return parse_or(inner, compile_static_regex);
    }

    parse_atom(trimmed, compile_static_regex)
}

fn parse_atom(input: &str, compile_static_regex: bool) -> Result<RuleExpr, String> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err("Expected predicate expression".to_string());
    }

    if let Some((lhs_raw, neg)) = strip_postfix_exists(trimmed) {
        let lhs = validate_lhs_path(lhs_raw)?;
        let node = RuleExpr::Exists(lhs);
        return Ok(if neg {
            RuleExpr::Not(Box::new(node))
        } else {
            node
        });
    }

    if let Some((lhs_raw, op, rhs_raw)) = split_binary_predicate(trimmed) {
        let lhs = validate_lhs_path(lhs_raw)?;
        let rhs_trim = rhs_raw.trim();
        if rhs_trim.is_empty() {
            return Err(format!(
                "Missing right-hand side value after operator in '{trimmed}'"
            ));
        }
        let rhs = parse_rhs(op, rhs_trim, compile_static_regex)?;
        return Ok(RuleExpr::Compare { lhs, op, rhs });
    }

    let bare = validate_lhs_path(trimmed)?;
    Ok(RuleExpr::BareBool(bare))
}

fn strip_postfix_exists(s: &str) -> Option<(&str, bool)> {
    if let Some(lhs) = s.strip_suffix("!exists")
        && lhs.chars().last().is_some_and(char::is_whitespace)
    {
        return Some((lhs.trim(), true));
    }
    if let Some(lhs) = s.strip_suffix("exists")
        && lhs.chars().last().is_some_and(char::is_whitespace)
    {
        return Some((lhs.trim(), false));
    }
    None
}

fn validate_lhs_path(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Empty left-hand side path in validation rule".to_string());
    }

    let mut in_single = false;
    let mut in_double = false;
    let mut bracket_depth: usize = 0;
    let mut brace_depth: usize = 0;

    for (idx, ch) in trimmed.char_indices() {
        if in_single {
            if ch == '\'' && !is_escaped(trimmed, idx) {
                in_single = false;
            }
            continue;
        }
        if in_double {
            if ch == '"' && !is_escaped(trimmed, idx) {
                in_double = false;
            }
            continue;
        }
        match ch {
            '\'' => {
                if bracket_depth == 0 {
                    return Err(format!("Unexpected quote in path '{trimmed}'"));
                }
                in_single = true;
            }
            '"' => {
                if bracket_depth == 0 {
                    return Err(format!("Unexpected quote in path '{trimmed}'"));
                }
                in_double = true;
            }
            '[' => bracket_depth += 1,
            ']' => {
                bracket_depth = bracket_depth
                    .checked_sub(1)
                    .ok_or_else(|| format!("Unbalanced ']' in path '{trimmed}'"))?;
            }
            '{' => brace_depth += 1,
            '}' => {
                brace_depth = brace_depth
                    .checked_sub(1)
                    .ok_or_else(|| format!("Unbalanced '}}' in path '{trimmed}'"))?;
            }
            c if c.is_whitespace() && bracket_depth == 0 && brace_depth == 0 => {
                return Err(format!(
                    "Invalid validation expression or unknown operator near '{trimmed}'"
                ));
            }
            '=' | '!' | '<' | '>' | '&' | '|' if bracket_depth == 0 && brace_depth == 0 => {
                return Err(format!(
                    "Malformed operator or token in validation expression '{trimmed}'"
                ));
            }
            _ => {}
        }
    }

    Ok(trimmed.to_string())
}

fn parse_rhs(op: CompareOp, rhs_trim: &str, compile_static_regex: bool) -> Result<RhsSpec, String> {
    match op {
        CompareOp::RegexMatch | CompareOp::RegexNotMatch => {
            let (pattern, flags) = parse_regex_literal(rhs_trim)?;
            let compiled = if compile_static_regex && !pattern.contains("${") {
                Some(compile_regex(&pattern, &flags)?)
            } else {
                None
            };
            Ok(RhsSpec::Regex {
                pattern,
                flags,
                compiled,
            })
        }
        CompareOp::In | CompareOp::NotIn => {
            let inner = rhs_trim
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .ok_or_else(|| {
                    format!("Operator 'in' / '!in' requires bracket list `[...]`, got '{rhs_trim}'")
                })?;
            let items = parse_in_list(inner)?;
            Ok(RhsSpec::List(items))
        }
        CompareOp::Eq | CompareOp::Ne => {
            if rhs_trim == "null" {
                return Ok(RhsSpec::Null);
            }
            Ok(RhsSpec::Literal(unquote_scalar(rhs_trim)?))
        }
        CompareOp::Gt | CompareOp::Ge | CompareOp::Lt | CompareOp::Le => {
            if rhs_trim == "null" {
                return Err(
                    "Ordering operators (<, <=, >, >=) cannot compare against null".to_string(),
                );
            }
            Ok(RhsSpec::Literal(unquote_scalar(rhs_trim)?))
        }
        CompareOp::Contains | CompareOp::NotContains => {
            if rhs_trim == "null" {
                return Err(
                    "Substring operators (contains, !contains) require a string or scalar"
                        .to_string(),
                );
            }
            Ok(RhsSpec::Literal(unquote_scalar(rhs_trim)?))
        }
    }
}

fn parse_in_list(inner: &str) -> Result<Vec<ListItem>, String> {
    let trimmed = inner.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    let mut items = Vec::new();
    let mut start = 0;
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;

    while i < trimmed.len() {
        let ch = trimmed[i..].chars().next().unwrap();
        let len = ch.len_utf8();
        if in_single {
            if ch == '\'' && !is_escaped(trimmed, i) {
                in_single = false;
            }
        } else if in_double {
            if ch == '"' && !is_escaped(trimmed, i) {
                in_double = false;
            }
        } else {
            match ch {
                '\'' => in_single = true,
                '"' => in_double = true,
                ',' => {
                    push_list_item(&trimmed[start..i], &mut items)?;
                    start = i + len;
                }
                _ => {}
            }
        }
        i += len;
    }
    push_list_item(&trimmed[start..], &mut items)?;
    Ok(items)
}

fn push_list_item(raw: &str, out: &mut Vec<ListItem>) -> Result<(), String> {
    let item = raw.trim();
    if item.is_empty() {
        return Err("Empty element in 'in [...]' list".to_string());
    }
    if item == "null" {
        out.push(ListItem::Null);
    } else {
        out.push(ListItem::Literal(unquote_scalar(item)?));
    }
    Ok(())
}

fn unquote_scalar(raw: &str) -> Result<String, String> {
    let s = raw.trim();
    if (s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')) {
        if s.len() < 2 {
            return Err(format!("Unclosed quote in '{s}'"));
        }
        let quote = s.chars().next().unwrap();
        let inner = &s[1..s.len() - 1];
        let mut out = String::with_capacity(inner.len());
        let mut chars = inner.chars();
        while let Some(ch) = chars.next() {
            if ch == '\\' {
                if let Some(next_ch) = chars.next() {
                    match next_ch {
                        '\\' => out.push('\\'),
                        'n' => out.push('\n'),
                        'r' => out.push('\r'),
                        't' => out.push('\t'),
                        c if c == quote => out.push(c),
                        other => {
                            out.push('\\');
                            out.push(other);
                        }
                    }
                } else {
                    return Err(format!("Trailing escape backslash in string '{s}'"));
                }
            } else {
                out.push(ch);
            }
        }
        Ok(out)
    } else {
        if s.starts_with('"') || s.starts_with('\'') || s.ends_with('"') || s.ends_with('\'') {
            return Err(format!("Unclosed string quote in '{s}'"));
        }
        if s.chars().any(char::is_whitespace)
            || s.contains("==")
            || s.contains("!=")
            || s.contains("&&")
            || s.contains("||")
        {
            return Err(format!(
                "Unquoted RHS contains invalid token spacing or operators: '{s}'"
            ));
        }
        Ok(s.to_string())
    }
}

fn parse_regex_literal(raw: &str) -> Result<(String, String), String> {
    let s = raw.trim();
    if s.starts_with('/') {
        let mut i = 1;
        let mut pattern = String::new();
        let mut found_end = None;
        while i < s.len() {
            let ch = s[i..].chars().next().unwrap();
            let len = ch.len_utf8();
            if ch == '\\' {
                let after = i + len;
                if let Some(esc) = s[after..].chars().next() {
                    let esc_len = esc.len_utf8();
                    if esc == '/' {
                        pattern.push('/');
                    } else {
                        pattern.push('\\');
                        pattern.push(esc);
                    }
                    i = after + esc_len;
                    continue;
                }
                return Err(format!("Trailing backslash in regex literal '{s}'"));
            }
            if ch == '/' {
                found_end = Some(i + len);
                break;
            }
            pattern.push(ch);
            i += len;
        }
        let end_idx = found_end.ok_or_else(|| format!("Unclosed regex literal '{s}'"))?;
        let flags = &s[end_idx..];
        for flag in flags.chars() {
            if !matches!(flag, 'i' | 'm' | 's' | 'u' | 'x') {
                return Err(format!("Unsupported regex flag '{flag}' in '{s}'"));
            }
        }
        Ok((pattern, flags.to_string()))
    } else if (s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\''))
    {
        Ok((unquote_scalar(s)?, String::new()))
    } else {
        Err(format!(
            "Regex pattern after =~ / !~ must be a quoted string or /pattern/ literal, got '{s}'"
        ))
    }
}

fn compile_regex(pattern: &str, flags: &str) -> Result<regex::Regex, String> {
    let mut builder = RegexBuilder::new(pattern);
    builder.size_limit(MAX_REGEX_SIZE_BYTES);
    for flag in flags.chars() {
        match flag {
            'i' => {
                builder.case_insensitive(true);
            }
            'm' => {
                builder.multi_line(true);
            }
            's' => {
                builder.dot_matches_new_line(true);
            }
            'u' => {
                builder.unicode(true);
            }
            'x' => {
                builder.ignore_whitespace(true);
            }
            other => {
                return Err(format!("Unsupported regex flag '{other}'"));
            }
        }
    }
    builder
        .build()
        .map_err(|e| format!("Invalid regex pattern '{pattern}': {e}"))
}

fn validate_balanced_delimiters(input: &str) -> Result<(), String> {
    let mut i = 0;
    let mut paren_depth: usize = 0;
    let mut bracket_depth: usize = 0;

    while i < input.len() {
        if let Some(quote) = quote_at(input, i) {
            i = scan_quoted_end(input, i, quote)
                .ok_or_else(|| format!("Unclosed quote in validation rule '{input}'"))?;
            continue;
        }
        if let Some(after_op) = regex_op_after_len(input, i) {
            let mut j = i + after_op;
            while j < input.len() && input[j..].starts_with(char::is_whitespace) {
                j += input[j..].chars().next().map_or(1, char::len_utf8);
            }
            if j < input.len() && input[j..].starts_with('/') {
                i = scan_regex_literal_end(input, j)
                    .ok_or_else(|| format!("Unclosed regex literal in '{input}'"))?;
                continue;
            }
            i += after_op;
            continue;
        }
        let ch = input[i..].chars().next().unwrap();
        let len = ch.len_utf8();
        match ch {
            '(' => paren_depth += 1,
            ')' => {
                paren_depth = paren_depth
                    .checked_sub(1)
                    .ok_or_else(|| format!("Unmatched ')' in '{input}'"))?;
            }
            '[' => bracket_depth += 1,
            ']' => {
                bracket_depth = bracket_depth
                    .checked_sub(1)
                    .ok_or_else(|| format!("Unmatched ']' in '{input}'"))?;
            }
            _ => {}
        }
        i += len;
    }

    if paren_depth != 0 {
        return Err(format!("Unclosed '(' in '{input}'"));
    }
    if bracket_depth != 0 {
        return Err(format!("Unclosed '[' in '{input}'"));
    }
    Ok(())
}

fn split_top_level_logical<'a>(input: &'a str, op: &str) -> Result<Vec<&'a str>, String> {
    let mut parts = Vec::new();
    let mut start = 0;
    let mut i = 0;
    let mut paren_depth: usize = 0;
    let mut bracket_depth: usize = 0;

    while i < input.len() {
        if let Some(next_i) = skip_non_code_span(input, i) {
            i = next_i;
            continue;
        }
        let ch = input[i..].chars().next().unwrap();
        match ch {
            '(' => paren_depth += 1,
            ')' => paren_depth = paren_depth.saturating_sub(1),
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            _ if paren_depth == 0 && bracket_depth == 0 && input[i..].starts_with(op) => {
                let piece = input[start..i].trim();
                if piece.is_empty() {
                    return Err(format!("Missing operand around '{op}' in '{input}'"));
                }
                parts.push(piece);
                i += op.len();
                start = i;
                continue;
            }
            _ => {}
        }
        i += ch.len_utf8();
    }

    let tail = input[start..].trim();
    if tail.is_empty() {
        return Err(format!(
            "Missing trailing operand after '{op}' in '{input}'"
        ));
    }
    parts.push(tail);
    Ok(parts)
}

fn strip_outer_parens(input: &str) -> Option<&str> {
    let trimmed = input.trim();
    if !trimmed.starts_with('(') || !trimmed.ends_with(')') {
        return None;
    }
    let mut i = 0;
    let mut depth: usize = 0;
    while i < trimmed.len() {
        if let Some(next_i) = skip_non_code_span(trimmed, i) {
            i = next_i;
            continue;
        }
        let ch = trimmed[i..].chars().next().unwrap();
        let len = ch.len_utf8();
        match ch {
            '(' => depth += 1,
            ')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 && i + len < trimmed.len() {
                    return None;
                }
            }
            _ => {}
        }
        i += len;
    }
    Some(&trimmed[1..trimmed.len() - 1])
}

fn split_binary_predicate(input: &str) -> Option<(&str, CompareOp, &str)> {
    const SYM_OPS: &[(&str, CompareOp)] = &[
        ("==", CompareOp::Eq),
        ("!=", CompareOp::Ne),
        (">=", CompareOp::Ge),
        ("<=", CompareOp::Le),
        ("=~", CompareOp::RegexMatch),
        ("!~", CompareOp::RegexNotMatch),
        (">", CompareOp::Gt),
        ("<", CompareOp::Lt),
    ];

    let mut i = 0;
    let mut paren_depth: usize = 0;
    let mut bracket_depth: usize = 0;

    while i < input.len() {
        if let Some(quote) = quote_at(input, i) {
            i = scan_quoted_end(input, i, quote)?;
            continue;
        }
        let ch = input[i..].chars().next()?;
        match ch {
            '(' => paren_depth += 1,
            ')' => paren_depth = paren_depth.saturating_sub(1),
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            _ if paren_depth == 0 && bracket_depth == 0 => {
                let slice = &input[i..];
                for &(tok, op) in SYM_OPS {
                    if slice.starts_with(tok) {
                        return Some((&input[..i], op, &input[i + tok.len()..]));
                    }
                }
                if i > 0
                    && input[..i]
                        .chars()
                        .next_back()
                        .is_some_and(char::is_whitespace)
                {
                    for (kw, op) in [
                        ("!contains", CompareOp::NotContains),
                        ("contains", CompareOp::Contains),
                    ] {
                        if let Some(after_kw) = slice.strip_prefix(kw)
                            && after_kw.chars().next().is_some_and(char::is_whitespace)
                        {
                            return Some((&input[..i], op, after_kw));
                        }
                    }
                    for (kw, op) in [("!in", CompareOp::NotIn), ("in", CompareOp::In)] {
                        if let Some(after_kw) = slice.strip_prefix(kw)
                            && after_kw
                                .chars()
                                .next()
                                .is_some_and(|c| c.is_whitespace() || c == '[')
                        {
                            return Some((&input[..i], op, after_kw));
                        }
                    }
                }
            }
            _ => {}
        }
        i += ch.len_utf8();
    }
    None
}

fn quote_at(s: &str, i: usize) -> Option<char> {
    let ch = s[i..].chars().next()?;
    (ch == '"' || ch == '\'').then_some(ch)
}

fn scan_quoted_end(s: &str, start: usize, quote: char) -> Option<usize> {
    let mut i = start + quote.len_utf8();
    while i < s.len() {
        let ch = s[i..].chars().next()?;
        let len = ch.len_utf8();
        if ch == '\\' {
            let after = i + len;
            let esc = s[after..].chars().next()?;
            i = after + esc.len_utf8();
            continue;
        }
        if ch == quote {
            return Some(i + len);
        }
        i += len;
    }
    None
}

fn regex_op_after_len(s: &str, i: usize) -> Option<usize> {
    let slice = &s[i..];
    (slice.starts_with("=~") || slice.starts_with("!~")).then_some(2)
}

fn scan_regex_literal_end(s: &str, slash_idx: usize) -> Option<usize> {
    let mut i = slash_idx + 1;
    while i < s.len() {
        let ch = s[i..].chars().next()?;
        let len = ch.len_utf8();
        if ch == '\\' {
            let after = i + len;
            let esc = s[after..].chars().next()?;
            i = after + esc.len_utf8();
            continue;
        }
        if ch == '/' {
            let mut end = i + len;
            while end < s.len() {
                let flag = s[end..].chars().next()?;
                if flag.is_ascii_alphabetic() {
                    end += flag.len_utf8();
                } else {
                    break;
                }
            }
            return Some(end);
        }
        i += len;
    }
    None
}

fn skip_non_code_span(s: &str, i: usize) -> Option<usize> {
    if let Some(quote) = quote_at(s, i) {
        return scan_quoted_end(s, i, quote);
    }
    if let Some(after_op) = regex_op_after_len(s, i) {
        let mut j = i + after_op;
        while j < s.len() && s[j..].starts_with(char::is_whitespace) {
            j += s[j..].chars().next().map_or(1, char::len_utf8);
        }
        if j < s.len()
            && s[j..].starts_with('/')
            && let Some(end) = scan_regex_literal_end(s, j)
        {
            return Some(end);
        }
    }
    None
}

fn is_escaped(s: &str, idx: usize) -> bool {
    let mut backslashes = 0usize;
    let bytes = s.as_bytes();
    let mut pos = idx;
    while pos > 0 && bytes[pos - 1] == b'\\' {
        backslashes += 1;
        pos -= 1;
    }
    backslashes % 2 == 1
}

fn is_ident_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '$')
}

fn starts_with_token(slice: &str, token: &str) -> bool {
    if let Some(rest) = slice.strip_prefix(token) {
        rest.chars().next().is_none_or(|c| !is_ident_char(c))
    } else {
        false
    }
}

fn parse_numeric_or_duration_ms(s: &str) -> Option<f64> {
    if let Ok(num) = s.parse::<f64>() {
        Some(num)
    } else {
        parse_duration(s).map(|d| d.as_millis() as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn eval_with_map(rule: &str, map: &HashMap<&str, ResolvedLhs>) -> Result<bool, String> {
        let expr = parse_validate_rule(rule, true)?;
        evaluate_expr(&expr, &|key| {
            map.get(key).cloned().unwrap_or(ResolvedLhs::Missing)
        })
    }

    #[test]
    fn test_precedence_parentheses_and_negation() {
        let map = HashMap::from([
            ("a", ResolvedLhs::Value("1".to_string())),
            ("b", ResolvedLhs::Value("2".to_string())),
            ("c", ResolvedLhs::Value("9".to_string())),
        ]);

        // Precedence: && binds tighter than || => (a == 1) || (b == 2 && c == 3) == true
        assert_eq!(eval_with_map("a == 1 || b == 2 && c == 3", &map), Ok(true));
        // Parentheses override precedence => (a == 1 || b == 2) && c == 3 == false
        assert_eq!(
            eval_with_map("(a == 1 || b == 2) && c == 3", &map),
            Ok(false)
        );
        // Negation & double negation
        assert_eq!(eval_with_map("!(b == 3) && !!a == 999", &map), Ok(false));
        assert_eq!(eval_with_map("!(b == 3) && !!(a == 1)", &map), Ok(true));
    }

    #[test]
    fn test_regex_slash_flags_escaped_slash_and_errors() {
        let map = HashMap::from([
            ("json.id", ResolvedLhs::Value("ORD-12345".to_string())),
            (
                "json.path",
                ResolvedLhs::Value("/api/v2/orders".to_string()),
            ),
            (
                "json.state",
                ResolvedLhs::Value("payment_authorized".to_string()),
            ),
        ]);

        assert_eq!(
            eval_with_map(r#"json.id =~ "^ORD-[0-9]+$""#, &map),
            Ok(true)
        );
        assert_eq!(eval_with_map(r#"json.id =~ /^ord-\d+$/i"#, &map), Ok(true));
        assert_eq!(eval_with_map(r#"json.id !~ /^INV-\d+$/"#, &map), Ok(true));
        assert_eq!(
            eval_with_map(r#"json.path =~ /^\/api\/v[12]\//"#, &map),
            Ok(true)
        );
        // Parens & || inside regex must not confuse logical splitter
        assert_eq!(
            eval_with_map(
                r#"(json.state =~ /^(ok|payment_authorized||done)$/ && json.id =~ /^ORD-\d+$/)"#,
                &map
            ),
            Ok(true)
        );

        // Invalid regex must return Err even inside Unary Not `!`
        assert!(eval_with_map(r#"!(json.id =~ "[unclosed")"#, &map).is_err());
        assert!(validate_rule_syntax(r#"!(json.id =~ /([unclosed/)"#).is_err());
        assert!(validate_rule_syntax(r#"json.id =~ /ok/z"#).is_err());
    }

    #[test]
    fn test_null_missing_exists_not_contains_and_not_in() {
        let map = HashMap::from([
            ("json.tx", ResolvedLhs::Null),
            ("json.literal_null", ResolvedLhs::Value("null".to_string())),
            ("json.msg", ResolvedLhs::Value("order approved".to_string())),
            ("json.tag", ResolvedLhs::Value("gold".to_string())),
            ("json.flag", ResolvedLhs::Value("true".to_string())),
        ]);

        // Explicit JSON null
        assert_eq!(eval_with_map("json.tx == null", &map), Ok(true));
        assert_eq!(eval_with_map("json.tx != null", &map), Ok(false));
        assert_eq!(eval_with_map("json.tx exists", &map), Ok(true));
        assert_eq!(eval_with_map("json.tx !exists", &map), Ok(false));
        assert_eq!(eval_with_map(r#"json.tx == "null""#, &map), Ok(false));
        assert_eq!(eval_with_map(r#"json.tx in [null, "ok"]"#, &map), Ok(true));

        // Omitted JSON key
        assert_eq!(eval_with_map("json.omitted == null", &map), Ok(true));
        assert_eq!(eval_with_map("json.omitted != null", &map), Ok(false));
        assert_eq!(eval_with_map("json.omitted exists", &map), Ok(false));
        assert_eq!(eval_with_map("json.omitted !exists", &map), Ok(true));
        assert_eq!(eval_with_map(r#"json.omitted != "foo""#, &map), Ok(false));

        // String "null" vs unquoted null
        assert_eq!(
            eval_with_map(
                r#"json.literal_null == "null" && json.literal_null != null"#,
                &map
            ),
            Ok(true)
        );

        // !contains, !in (including quoted commas), and bare boolean
        assert_eq!(
            eval_with_map(
                r#"json.msg !contains "rejected" && json.tag !in ["a,b", "silver"] && json.flag"#,
                &map
            ),
            Ok(true)
        );
    }

    #[test]
    fn test_syntax_validation_and_status_detection() {
        assert!(rule_mentions_response_status(
            "(response.status == 404 || response.status == 410) && json.tx == null"
        ));
        assert!(!rule_mentions_response_status(
            r#"json.note == "response.status == 404""#
        ));

        for bad in [
            "",
            "()",
            "a == 1 &&",
            "|| b == 2",
            "!",
            "(a == 1",
            "a == 1)",
            "a === 1",
            "json.x equals 5",
            r#"json.x == "unclosed"#,
        ] {
            assert!(
                validate_rule_syntax(bad).is_err(),
                "expected err for: {bad}"
            );
        }

        // Valid rules with special quoted/bracketed content
        assert!(validate_rule_syntax(r#"response.body == "{bad json""#).is_ok());
        assert!(
            validate_rule_syntax(
                r#"json.details[0]["@type"] == "type.googleapis.com/Err" && json.id =~ "^${prefix}-[0-9]+$""#
            )
            .is_ok()
        );
    }
}
