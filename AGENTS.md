# Botlimiter

## Repository state
- This directory is intentionally minimal: only `AGENTS.md` and `continue.sh` are present.
- Not currently a git repository; no manifests, source code, build/test/lint config, or CI workflows are present.
- Do not add speculative commands or structure here; update this file when real tooling is added.

## Constraints
- Do not edit or remove `continue.sh`.
- If this becomes a git repo, add `continue.sh` to `.gitignore`.

## Project goal
- Build a proof-of-concept (app/program/plugin/etc.) that monitors public internet request sources (e.g., HTTP/HTTPS).
- Track request frequency by attributes such as IP address, host header, and user agent.
- Apply configurable throttling/tarpitting that increases response delay per source using a mathematical function (linear, quadratic, exponential, etc.).
- Keep the result suitable for hosting on GitHub as a proof of concept.
