# Security Policy

## Reporting a vulnerability

Please **do not** open a public issue for security problems.

Use GitHub's private vulnerability reporting for this repository: open the
**Security** tab and choose **Report a vulnerability**. If that entry point is
not available to you, contact the maintainer privately through GitHub rather
than posting details in a public issue.

When reporting, please include:

- a description of the issue and its impact;
- reproduction steps that contain **no** credentials, tokens, private audio,
  transcripts, presigned URLs, or production data;
- the affected component (server / control plane, worker, operator API,
  source adapters) and the commit or version you observed it on.

Reports are handled on a best-effort basis by a single maintainer. There is
no SLA and no bounty program; fixes land on `main`.

## Scope

stt-hub is a self-hosted system for a **trusted LAN**. The security-relevant
surface in the current codebase:

- **Authentication**: the client bearer token (`STT_HUB_CLIENT_TOKEN`) and the
  separate worker credential used by the internal API.
- **Source handling**: file upload; URL submission, which the server fetches
  under SSRF controls (explicit connect and overall timeouts, redirects not
  followed, private / link-local / loopback / cloud-metadata addresses
  refused); and garage / S3 object sources.
- **Short-lived source grants**: workers fetch media through signed, expiring
  grant documents bound to a job attempt. Source locators, presigned URLs,
  private paths and credentials are never placed into broker messages, log
  lines, or the database.
- **Result access and export**: job status, result JSON, and TXT/SRT artifacts
  are served to authenticated callers within the retention window.
- **Worker and server permissions**: the control plane runs as a single
  process on the NAS; workers run with the user's own desktop permissions and
  never receive elevated access.

Not in scope / not claimed:

- No penetration test, audit, or compliance certification has been performed.
  Nothing in this repository should be read as one.
- stt-hub is **not a multi-tenant cloud service**: there is no per-tenant
  isolation, billing, or internet-facing hardening. Run it on a trusted LAN
  and protect any exposure yourself (reverse proxy, firewall, VPN).

## Supported versions

- Current status: **internal alpha**. Security fixes land on `main`; there are
  no backported patches for earlier states.
- Support is best-effort, with no SLA.
