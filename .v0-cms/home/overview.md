---
title: Overview
summary: ctxbus is a local-first context bus that lets coding assistants share messages, facts, and work across tools on your machine.
features:
  - title: Durable messaging
    text: Keep room history across restarts and trace causal replies back to the messages that prompted them.
  - title: Room isolation
    text: Scope access by room. FlowDenied blocks transfers that would cross a protected boundary.
  - title: Versioned facts
    text: Preserve conflicting versions side by side until you explicitly resolve them.
  - title: Read-only runner
    text: Run supported Linux tasks inside bubblewrap with read-only access to the project.
  - title: Signed updates
    text: Verify release manifests with Ed25519 and roll back the binary when needed.
  - title: Recovery checks
    text: A recovery interlock blocks unsafe work while you review uncertain effects and verify Checkpoints.
---
