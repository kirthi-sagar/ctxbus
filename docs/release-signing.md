# Release signing and external history checkpoints

## Offline release custody

Use a trusted offline machine and a private directory on a filesystem that supports hard links. Keep the signing seed and its encrypted recovery copy offline. Never put the seed in a repository, CI secret, command argument, terminal transcript or chat. Use separate keys for release signing and workspace administration.

```sh
umask 077
ctxbus release keygen --out release
```

This creates `release.key` (64 lowercase hex characters, owner-only on Unix) and `release.pub` (JSON containing `public_key` and `key_id`). The ID is the first 16 lowercase hex characters of SHA-256 over the **raw public key bytes**. Distribute the public key independently. Authenticate it through a second channel before enrolling it. Protect both files with private directory permissions on Windows too.

## Sign a reviewed build

1. On the connected release host, authenticate with draft access and download the draft archives into a fresh directory. Run from the intended GitHub repository.

```sh
gh release download v0.9.1 --pattern '*.tar.gz' --pattern '*.zip' --dir dist
gh release download v0.9.1 --pattern SHA256SUMS
(cd dist && sha256sum -c ../SHA256SUMS)
```

2. Transfer the archives and SHA256SUMS to the offline signer. Repeat the checksum check there. Independently confirm the complete platform inventory, build provenance, tag and source commit. Set `COMMIT` to the verified 40-character lowercase commit SHA and `KEY_ID` to the 16-character lowercase hex ID from `release.pub`. The builder accepts only regular `.tar.gz` and `.zip` files in a nonempty flat directory. Keep checksums and manifest files outside it. Use ASCII letters, digits, dot, underscore and hyphen without double dots. Symlinks and subdirectories are refused. Check the offline clock before building.

```sh
ctxbus release manifest --tag v0.9.1 --commit "$COMMIT" --key-id "$KEY_ID" --dir dist --out RELEASE_MANIFEST.json
cat RELEASE_MANIFEST.json
# Review the sorted names, SHA-256 hashes, lengths, commit, tag and UTC timestamp before signing.
ctxbus release sign --key release.key --manifest RELEASE_MANIFEST.json --out RELEASE_MANIFEST.sig
```

Public releases still use manifest v1 by default. For a controlled rollout to v2-aware updaters only, append both `--min-schema-version 6 --max-schema-version 7` (example inclusive bounds) to the manifest command. Use only a tested range. The existing signature covers both fields. Both update modes check every local workspace under the configured home before installation. Older clients and bootstrap installers require v1.

The builder hashes the archives. The signer validates the manifest and key ID without rereading the archives. Neither command overwrites existing output.

3. Transfer only the manifest and signature back to the connected host. Confirm that the draft archives still match the signed inventory, then attach both files. Use a fresh check directory and run the following under `set -e`. Publish only if the draft contains exactly the three reviewed archives, SHA256SUMS and the two matching signed manifest files, and every comparison passes. Recovery uploads also require a draft.

```sh
gh release upload v0.9.1 RELEASE_MANIFEST.json RELEASE_MANIFEST.sig
gh release download v0.9.1 --pattern 'RELEASE_MANIFEST.*' --dir check
cmp RELEASE_MANIFEST.json check/RELEASE_MANIFEST.json
cmp RELEASE_MANIFEST.sig check/RELEASE_MANIFEST.sig
test "$(gh release view v0.9.1 --json isDraft --jq .isDraft)" = true
gh release download v0.9.1 --pattern '*.zip' --pattern '*.tar.gz' --pattern SHA256SUMS --dir check
cmp SHA256SUMS check/SHA256SUMS
(cd check && sha256sum --strict -c SHA256SUMS)
gh release edit v0.9.1 --draft=false
```

The signed bytes are ASCII `ctxbus-release-manifest-v1`, one LF, then ctxbus canonical JSON of the manifest. The detached signature is exactly 128 lowercase hex characters without a trailing newline. Publish the JSON and signature beside the archives and SHA256SUMS. Publication is a separate manual step. Never upload the private seed.

## Enrollment and rotation

The updater and bootstrap scripts pin offline key `cc251d9424529763`. Update both installer pins during rotation. Authenticate the installer itself independently. Both scripts check SHA256SUMS and use OpenSSL 3+ on PATH to verify the exact canonical builder output, tag, asset name, digest and byte size. Missing or invalid signed assets and verification failures then stop installation. Without a supported OpenSSL CLI (including LibreSSL-only hosts), both scripts refuse installation unless the operator sets `CTXBUS_ALLOW_UNVERIFIED_BOOTSTRAP=1` or passes `-AllowUnverifiedBootstrap`. This fallback cannot authenticate a compromised release. Install OpenSSL 3 first if signatures are required.

The updater accepts manifest format 1. It checks the selected workspace before installation. Explicit `--to` rollbacks warn and require a compatible local schema. Older unknown targets are refused for versioned databases. Check other workspaces separately and restore compatible backups before downgrading. `--check` does not require local data.

```sh
ctxbus update --check --to v0.9.1 --release-pubkey "$VERIFIED_PUBLIC_KEY"
ctxbus update --to v0.9.1 --release-pubkey "$VERIFIED_PUBLIC_KEY"
```

An explicit pin replaces the built-in set for that invocation. Signed checks download and verify the archive. With any built-in key, a pin, or `--require-signed`, missing or invalid signed assets stop the update. Without a trusted key, `--require-signed` cannot succeed. Pin an exact tag when freshness matters. A valid older signature can be replayed.

For rotation, first ship a build trusting both keys, signed by the old key. Allow time for clients to upgrade. Then sign new releases with the new key. Retire the old key in a subsequent build. If the old key is compromised, distribute a verified replacement pin independently and remove the compromised key immediately.

## External workspace checkpoints

```sh
ctxbus --operator checkpoint export --out history.json
ctxbus checkpoint verify history.json --pubkey "$VERIFIED_T0_PUBLIC_KEY"
ctxbus checkpoint verify history.json --pubkey "$VERIFIED_T0_PUBLIC_KEY" --against-live
```

Export prints the workspace T0 public key in hex. Authenticate and pin it separately while the host is trusted. Keep the newest checkpoint outside the workspace on independent storage. A local attacker who can replace both a checkpoint and its trusted public key can defeat this check.

Format 3 signs the history coordinates and separate policy and operational digests. Policy covers peer authorization, rooms, ACLs, HOLD, epoch, role and recovery incarnation. Operations include work, approvals, staged patch metadata, session restrictions, cursors, facts, event receipts and budgets. External CA files, patch bytes and local client journals require separate protection.

T0 signs the ASCII domain `ctxbus-checkpoint-v3`, one LF and canonical JSON. Verification accepts the corresponding v1 history-only and v2 combined-state signatures. Check `policy_state_covered` and `operational_state_covered` before interpreting matches. Without `--against-live`, only the signed document is verified. With it, inspect `history_verified`, `epoch_valid`, `policy_match` and `operational_match`. A history mismatch or epoch regression fails verification. Policy or operational drift alone does not fail the history check. Investigate false matches before trusting the new state, even on exit zero. A restore intentionally changes policy identity. A checkpoint cannot recover lost data or attest to later events.
