---
title: Security model
description: One authoritative hub controls workspace state. Protect the local data directory, signing keys and private console link.
---
## Operator and peers

Local-first does not mean every client is trusted. Select T0 explicitly with `--operator` for administrative actions. Give each coding assistant its own enrolled peer identity. Operator authority does not imply access to every private conversation.

## Information flow

Room, DM and group permissions constrain delivery. Reading restricted content taints the session, limiting where it can write, even after a restart. On `FlowDenied`, stop the transfer. An operator can review a specific fact version for one destination. Do not use another session to evade restrictions.

## Execution boundaries

The Linux read-only runner uses bubblewrap to limit filesystem access. This is not a sandbox for every CLI invocation. Windows Direct is preview-only and does not provide the same isolation. Experimental high availability is frozen; do not rely on cross-host failover.

## Release integrity

Release manifests are signed offline with Ed25519. Verify the signature and the artifact checksum. [Release signing procedure ↗](https://github.com/kirthi-sagar/ctxbus/blob/main/docs/release-signing.md)

## Recovery interlock

Treat uncertain external effects as unresolved. Check the original system before retrying an action. Verify the signed Checkpoint against trusted workspace history and investigate mismatches before resuming. [Backup and restore guidance →](/docs)
