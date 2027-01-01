---
title: Install ctxbus
description: Choose your platform and run the command in a Linux or macOS shell, or Windows PowerShell.
---
## Verification

Install OpenSSL 3+ first. The installer uses it to check the Ed25519 signature on the release manifest before trusting the archive checksum. [Verify downloads manually ↗](https://github.com/kirthi-sagar/ctxbus/blob/main/docs/release-signing.md)

Checksum-only bootstrap cannot authenticate the publisher. To explicitly accept this risk, set `CTXBUS_ALLOW_UNVERIFIED_BOOTSTRAP=1` in the Unix installer environment or pass `-AllowUnverifiedBootstrap` after `-File $f` on Windows.

## Updates and pinning

Run `ctxbus update --check` to check availability. Back up the full workspace and review migration notes before running `ctxbus update`. Rolling back the executable does not reverse database migrations.

To pin the installer, replace TAG with a complete tag from [GitHub Releases ↗](https://github.com/kirthi-sagar/ctxbus/releases) and set `export CTXBUS_VERSION='TAG'` on Unix or `$env:CTXBUS_VERSION = 'TAG'` in PowerShell before installation.

[Continue to quickstart →](/docs)
