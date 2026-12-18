# VynRelay Servers

VynRelay supports multiple server implementations sharing a single canonical protocol and behavior specification.

- **[Canonical Server Specification (`SPEC.md`)](./SPEC.md)** — Language-agnostic pseudocode definition covering packets, WebSocket/SSE transport routing, auth/ACL hooks, topic wildcard matching, at-least-once ACK retries, persistence schema, environment variables, and the 18-case conformance test matrix.

## Implementations

| Language | Path | Package / Crate | Status | Transports | Persistence | Embedding Mode |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **TypeScript / Node.js** | [`./typescript`](./typescript) | `@vynelix/vynrelay-server` | Stable | WS + SSE | Memory, Redis | Shared Port (`attach`) & Dedicated Port |
| **Rust** | [`./rust`](./rust) | `vynrelay-server` | v1.0 | WS + SSE | Memory, Redis | Shared Port (`Axum` `router()`) & Dedicated Port |

## Quick Links

- [TypeScript Server Guide](./typescript/README.md)
- [Rust Server Guide](./rust/README.md)
- [Protocol & Pseudocode Specification](./SPEC.md)

## Adding a New Server Language

To add a server in another language (e.g., Go, Python, Java, C#):

1. Create a directory at `server/<language>/`.
2. Implement every data structure, route, algorithm, Redis key format, and environment variable defined in [`./SPEC.md`](./SPEC.md).
3. Add a conformance test suite covering all 18 scenarios in `SPEC.md` Section 7.
4. Provide a multi-stage `Dockerfile` and `README.md` matching the existing server packages.
5. Add an entry to the table above and update the root [`README.md`](../README.md).
