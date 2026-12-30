# Security and provider access

This downloader reads public blockchain data. It does not need a wallet, signing key, seed phrase or token approval. Never enter those in the app or configuration files.

- Treat a provider endpoint as a secret: a key may be embedded in the path or query. Use the environment variables described in the [quick start](README.md) or a local secret manager. Avoid literal credentials in shell history, screenshots, notebooks, configuration templates and issue reports.
- Use trusted encrypted endpoints. The default gateway reads `THEGRAPH_API_KEY` from the process environment and sends it in an authorization header only for the supported The Graph gateway address pattern. An arbitrary custom endpoint does not receive that header.
- Use the Streamlit launcher on a trusted local machine. Do not expose it through a public proxy. Masked inputs are not a secure vault. Close the app and clear environment variables when done.
- Treat previous downloads, caches, logs, configuration files and checkpoints as private. Check their contents before sharing. Never load an untrusted Python pickle: deserialization can execute code. Use Parquet for the event workflow.

## If a credential was exposed

Revoke it at its provider, inspect usage and billing, and issue a new restricted credential if needed. Replace it in local integrations. Removing a value in a later commit does not revoke it or remove copies in history, forks or caches. Do not test a leaked key. Coordinate any history cleanup separately with repository administrators.

## Reporting a problem

Use GitHub's private vulnerability reporting option if enabled, otherwise contact the maintainer privately. Include the affected version, a minimal reproducer using placeholders, and the expected and observed behavior. Do not attach real credentials, complete provider responses or private run directories to a public issue.
