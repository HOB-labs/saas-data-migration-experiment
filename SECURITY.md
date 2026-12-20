# Security and privacy

Use your own least-privilege credentials. The repository supplies no API keys, cloud accounts, private keys, source datasets, browser sessions or historical experiment outputs. Keep secrets in environment variables or an ignored local `.env` file. Never paste secrets into issues, review rationales, prompts or screenshots.

Use disposable benchmark checkouts and isolated test databases. Live runs can send source code, schema evidence or screenshots to the selected provider and can create billable warehouse resources. Inspect the selected configuration and permissions first. Local review interfaces are intended for localhost only; they are not authenticated multi-user services.

Generated evidence can contain source data and personal information. Review it before sharing. Runtime output directories are ignored, but `.gitignore` is not a secret scanner. Before any push, inspect `git diff --cached` and run a credential scanner, for example `gitleaks dir . --redact` and `gitleaks git . --redact`.

Report security problems through the repository owner's private GitHub contact or GitHub private vulnerability reporting if enabled. Do not publish credentials in a public issue. Revoke and replace a credential that has been exposed; deleting it from a repository does not revoke it.
