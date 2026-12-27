# Release signing and external history checkpoints

## Offline release custody

Use a trusted offline machine and a private directory on a filesystem that supports hard links. Keep the signing seed and its encrypted recovery copy offline. Never put the seed in a repository, CI secret, command argument, terminal transcript or chat. Use separate keys for release signing and workspace administration.

```sh
umask 077
ctxbus release keygen --out release
```

This creates `release.key` (64 lowercase hex characters, owner-only on Unix) and `release.pub` (JSON containing `public_key` and `key_id`). The ID is the first 16 lowercase hex characters of SHA-256 over the **raw public key bytes**. Distribute the public key independently. Authenticate it through a second channel before enrolling it. Protect both files with private directory permissions on Windows too.

## Sign a reviewed build

1. Transfer the final archives, exact tag and full source commit to the offline machine. Independently validate the build provenance, compute each archive's SHA-256 and length in bytes, and check the release tag against the source. Signing authenticates the reviewed inventory. It cannot establish how a binary was built.
2. Prepare `RELEASE_MANIFEST.json` with exactly these fields. Replace all placeholders. List each downloadable platform archive once using its exact basename. Use ASCII letters, digits, dot, underscore and hyphen. Avoid double dots and paths.

```json
{
  "format_version": 1,
  "tag": "v0.8.0",
  "commit_sha": "<40 lowercase hex digits>",
  "key_id": "<16 lowercase hex digits from release.pub>",
  "created_at_utc": "2026-12-27T12:00:00Z",
  "assets": [
    {
      "name": "ctxbus-v0.8.0-x86_64-unknown-linux-gnu.tar.gz",
      "sha256": "<64 lowercase hex digits>",
      "size_bytes": 12345678
    }
  ]
}
```

3. Sign only after reviewing the inventory. The helper validates the schema and key ID. It does not read or hash archives for you.

```sh
ctxbus release sign --key release.key --manifest RELEASE_MANIFEST.json --out RELEASE_MANIFEST.sig
```

The signed bytes are ASCII `ctxbus-release-manifest-v1`, one LF, then ctxbus canonical JSON of the manifest. The detached signature is exactly 128 lowercase hex characters without a trailing newline. Publish the JSON and signature beside the archives and SHA256SUMS. Publication is a separate manual step. Never upload the private seed.

## Enrollment and rotation

The built-in `TRUSTED_RELEASE_KEYS` in `crates/transport/src/signing.rs` starts empty. Enroll reviewed `(key_id, public_key_hex)` pairs there and ship the trust update through an independently authenticated channel. Until enrollment, default updates use unsigned SHA256SUMS. The shell and PowerShell installers still use checksums.

```sh
ctxbus update --check --to v0.8.0 --release-pubkey "$VERIFIED_PUBLIC_KEY"
ctxbus update --to v0.8.0 --release-pubkey "$VERIFIED_PUBLIC_KEY"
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

T0 signs ASCII `ctxbus-checkpoint-v1`, one LF, and canonical JSON of the checkpoint. Verification without `--against-live` checks the document alone. The live check also verifies the chain, workspace, epoch, head and historical hashes, including archived segments. It can take time on large histories. A mismatch warrants investigation before resuming automation. A checkpoint cannot recover lost data or detect changes strictly after its recorded head. Keep separate database and identity backups.
