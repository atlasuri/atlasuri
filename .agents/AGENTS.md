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
