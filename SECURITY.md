# Security Policy

This library handles cached application data and optionally provides encryption-at-rest and integrity
hooks, so security reports are taken seriously.

## Reporting a vulnerability

Please **do not open a public issue**. Use GitHub's private reporting:
**Security → Report a vulnerability** on https://github.com/veltany/object-cache/security/advisories/new

Include a description, affected versions, and a minimal reproduction if possible. You will get an
acknowledgement within 7 days. Fixes ship as patch releases with a published advisory and credit
(unless you prefer otherwise).

## Supported versions

While the project is `0.x`, only the latest minor release receives security fixes.

## Scope notes

- The scoped-cache facade (`createCacheScope`) is in-process capability isolation. It is not a sandbox
  for hostile code; see the README's trust-boundary section.
- The default integrity sealer (SHA-256) detects corruption and moved entries, not a malicious backend
  writer. Use `HmacIntegritySealer` when the cache backend is not fully trusted.
