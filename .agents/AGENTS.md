# Atlasuri Project Rules

## Validation and Testing
- **Production-Grade Validation**: For every incremental step we take, we must validate the code as if this is a production system. Assume nothing is "local only". All code paths, configurations, and environment assumptions must be production-ready and rigorously tested at each step before moving forward.
- **Enterprise-Grade Comprehensive Functionality**: Atlasuri is being built as an enterprise-grade software to compete with established tools like JMeter. On every future feature, you MUST proactively ask me about comprehensive functionality, edge cases, failure states (e.g. what happens when a dependency goes offline?), and build in robust monitoring and graceful degradation by default.

## Engineering & Testing Discipline (Postmortem Rules)
Follow [TESTING_GUIDELINES.md](../TESTING_GUIDELINES.md) on every feature, bug fix, and release:
- **No Parser-Only Validation**: Every DSL feature or fix requires a `RunManager` runtime execution test in `tests/`. Never leave unexecuted `.yaml` fixtures under `tests/` as a substitute for automated tests.
- **Test Cross-Subsystem Boundaries End-to-End**: Validate complete handoff chains (`Script -> VuContext -> Control Flow -> Protocol -> Extract -> Script/Validate -> Storage/UI`), including exact DSL syntax users write (`${$var}`, `${$context.var}`, `${$item.field}`).
- **Require Real Wire Protocol Tests**: Never rely on `mock_strategy: required` alone. Every protocol or client change must include `mock_strategy: disabled` live-transport tests verifying actual requests/headers on the wire and real proxy/environment behavior.
- **Fail Loudly, Never Silently**: Unresolved loop sources, invalid expressions, misspelled config keys, and script/extraction errors must record explicit failures rather than silently returning `StepStatus::Success`.
- **Exercise Edge Cases, Data Types & Payload Formats**: Every engine change must test empty and large arrays, leading-zero strings (`"00123"`), Unicode, special URL/JSON characters, non-JSON payloads (XML, HTML error pages, plaintext, `204` empty bodies), negative failure paths, secret redaction, and multi-VU `VuContext` isolation.
- **Keep Code and eDSL Specification in Sync**: Never let implementation and [DSL_SPECIFICATION.md](../DSL_SPECIFICATION.md) drift, because `atlasuri mcp` serves `DSL_SPECIFICATION.md` directly via `get_dsl_specification`. Every DSL, protocol, validator, or engine change MUST update `DSL_SPECIFICATION.md` in the same change, and any unimplemented or planned RFC features MUST be clearly marked `[PLANNED / NOT YET IMPLEMENTED]`.
- **Follow `rust-skills` Rust Best Practices**: Always read `/Users/georgeatluri/.gemini/config/skills/rust-skills/SKILL.md` (and relevant rule files in its `rules/` directory) before writing, reviewing, or refactoring Rust code — especially Ownership (`own-*`), Error Handling (`err-*`), Async (`async-*`), and Observability (`obs-*`) rules.

## Module Cohesion & File Growth Guardrails
Keep every `.rs` file focused on one cohesive sub-domain so changes stay reviewable and context-bounded:

1. **Cohesion & Layer Separation:**
   - Do not mix transport/protocol handlers (HTTP, gRPC, MCP), business orchestration, and SQL/storage queries in the same file.
   - Split a single large service/struct (`SqlStore`, `McpServer`, `Compiler`, `ManagerGrpcService`) across domain-focused sibling submodules (`impl Foo` per domain) rather than growing one monolithic `impl` block.

2. **Split Triggers (Soft Ceiling + Structural Smells):**
   - **Soft size trigger (~600–800 lines of non-test code):** Before adding a new feature/sub-domain to a file already over ~600 lines, place the new capability in a sibling submodule instead of appending.
   - **Hard ratchet (`tests/repo_hygiene_test.rs`):** New `src/**/*.rs` files must stay at or below `1,000` lines; grandfathered legacy files may not grow past their recorded cap.
   - **Section banner smell:** Needing banner comments (`// === ... ===`) to separate multiple concerns inside one file.
   - **Inline test bloat:** Move `#[cfg(test)] mod tests` to a sibling `tests.rs` (`#[cfg(test)] mod tests;`) once tests exceed ~150 lines.

3. **Safe Refactor Discipline:**
   - **New features:** Add new sub-domains as sibling files; do not mix full legacy file splits into feature/bug-fix PRs.
   - **Legacy decomposition:** Refactor existing large files incrementally in dedicated pure-move passes (`foo.rs` -> `foo/mod.rs` keeping exports, core types, and wiring only), preserving public paths and running `cargo check --tests` after each pass.
