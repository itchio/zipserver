[![test](https://github.com/itchio/zipserver/actions/workflows/test.yml/badge.svg)](https://github.com/itchio/zipserver/actions/workflows/test.yml)

# zipserver

Zipserver is an HTTP service and CLI tool for working with zip files on Google Cloud Storage. It can extract zip files, copy files between storage targets, download URLs to storage, and more.

## Installation

```bash
go install github.com/itchio/zipserver@latest
```

## Configuration

Create a config file `zipserver.json`:

```json
{
  "PrivateKeyPath": "path/to/service/key.pem",
  "ClientEmail": "111111111111@developer.gserviceaccount.com",
  "Bucket": "my-bucket",
  "ExtractPrefix": "extracted"
}
```

More config settings can be found in `zipserver/config.go`.

### Target extract settings

Storage targets can override the base extract prefix used for files extracted
to that target. If a target omits `ExtractPrefix`, it inherits the global
`ExtractPrefix`. Set target `ExtractPrefix` to `"."` to extract at the bucket
root, so the HTTP `prefix` parameter is used directly.

### Target compression settings

Compression is enabled per storage target, but the concurrency cap is a
process-wide resource budget set on the top-level config:

| Top-level config field | Description | Default |
| --- | --- | --- |
| `CompressMaxConcurrent` | Maximum number of files compressed at once across the whole process. | `4` |
| `CopyMaxConcurrent` | Maximum number of copy operations at once across the whole process. | `16` |

Primary/default extraction does not compress files. When compression is enabled on a target, matching files are compressed during extract and uploaded with the matching `Content-Encoding` (`gzip` by default, or `br` with `CompressFormat`) only when compression makes the file smaller. A single extract request can opt out of compression entirely with the `disableCompression=true` parameter (see [Extract](#extract)).

Note that the compressed object is the only stored representation. Gzip is much more broadly supported than brotli, but clients still need to request or decode the selected encoding. Use `"br"` only when all consumers of the target accept brotli (modern browsers do over HTTPS; plain `curl` or naive SDK downloads do not automatically decode it).

| Storage target field | Description | Default |
| --- | --- | --- |
| `CompressEnabled` | Enable compression for files extracted to this target. | `false` |
| `CompressFormat` | Compression format: `"gzip"` or `"br"` (brotli). | `"gzip"` |
| `CompressMinSize` | Minimum file size in bytes before attempting compression. Set to `0` to compress files of any size. | `1024` |
| `CompressLevel` | Compression level, interpreted in the chosen format's range: gzip `-2`=Huffman-only, `-1`=default, `1`=fastest … `9`=best; brotli `1`=fastest … `11`=best. Out-of-range or `0` falls back to the default (brotli's level `0` is not selectable). | `5` |
| `CompressExtensions` | File extensions eligible for compression (with or without leading dot). | `[".html",".js",".css",".svg",".wasm",".wav",".glb",".pck",".json",".mem",".gltf",".data",".symbols",".ttf",".otf",".map",".xml",".txt",".symbolmap",".obj",".bin"]` |

## Limits

All limits are configured in `zipserver.json` using the names below. For `extract` and `list`, you can override limits per request via HTTP query parameters. CLI overrides are available for `extract` via flags, and `--threads` can override `ExtractionThreads`. A value of `0` means "unbounded" for all limits except `ExtractionThreads` (which uses `GOMAXPROCS`, and is forced to at least 1).

| Config field | Applies to | Description | Default |
| --- | --- | --- | --- |
| `MaxInputZipSize` | list, extract | Maximum size (bytes) of the input zip file (compressed). | `104857600` |
| `MaxFileSize` | extract | Maximum uncompressed size (bytes) for a single file. | `209715200` |
| `MaxTotalSize` | extract | Maximum total uncompressed size (bytes) across all files. | `524288000` |
| `MaxNumFiles` | extract | Maximum number of files in the archive. | `100` |
| `MaxFileNameLength` | extract | Maximum path length for a file name in the archive. | `255` |
| `ExtractionThreads` | extract | Number of worker threads used during extraction. | `4` |
| `MaxListFiles` | list | Maximum number of files returned by list. | `50000` |
| `MaxPeekBytes` | peek | Maximum bytes returned by peek. | `1048576` |

## Usage

Zipserver can run as an HTTP server or execute operations directly via CLI commands. Operational commands output JSON; `server`, `testzip`, `dump`, and `version` print human-readable output.

```bash
zipserver --help              # Show all commands
zipserver <command> --help    # Show help for a specific command
```

### Commands

| Command | Description | Storage | HTTP Endpoint |
|---------|-------------|---------|---------------|
| `server` | Start HTTP server (default) | n/a | |
| `extract` | Extract a zip file to storage | Source read, optional target write | `/extract` |
| `copy` | Copy a file to target storage or different key | Source read, target or source write | `/copy` |
| `delete` | Delete files from storage | Target write | `/delete` |
| `peek` | Read the first bytes of an extracted storage object | Source or target read | `/peek` |
| `list` | List files in a zip archive | Source read, URL, or local file | `/list` |
| `slurp` | Download a URL and store it | Source write, or optional target write | `/slurp` |
| `testzip` | Extract and serve a local zip file via HTTP for debugging | local only | |
| `dump` | Dump parsed config and exit | n/a | |
| `version` | Print version information | n/a | |

## HTTP Server

Start the server:

```bash
zipserver server --listen 127.0.0.1:8090
```

Set `AuthBearerToken` in `zipserver.json` to require bearer token authentication
for every HTTP endpoint:

```json
{
  "PrivateKeyPath": "path/to/service/key.pem",
  "ClientEmail": "111111111111@developer.gserviceaccount.com",
  "Bucket": "my-bucket",
  "ExtractPrefix": "extracted",
  "AuthBearerToken": "long-random-token-here"
}
```

```bash
curl -H "Authorization: Bearer long-random-token-here" \
  "http://localhost:8090/status"
```

Bearer authentication protects access to the service, but it does not encrypt
traffic. Use TLS when serving across a network.

### Monitoring Endpoints

| Endpoint | Description |
|----------|-------------|
| `/status` | Show currently running tasks (held locks per operation type) |
| `/metrics` | Prometheus-compatible metrics |

**Example `/status` response:**
```json
{
  "copy_locks": [],
  "extract_locks": [{"Key": "s3backup:zips/large.zip", "LockedAt": "...", "LockedSeconds": 12.5}],
  "slurp_locks": [],
  "delete_locks": []
}
```

## Extract

Extract a zip file and upload individual files to a prefix.

**CLI:**
```bash
# Extract from storage key
zipserver extract --key zips/my_file.zip --prefix extracted/

# Extract from local file
zipserver extract --file ./local.zip --prefix extracted/

# With limits
zipserver extract --key zips/my_file.zip --prefix extracted/ \
  --max-file-size 10485760 --max-num-files 100

# Override extraction threads (global flag)
zipserver --threads 8 extract --key zips/my_file.zip --prefix extracted/

# With a target storage and file filter
zipserver extract --key zips/my_file.zip --prefix extracted/ \
  --target s3backup --filter "assets/**/*.png"

# Extract specific files by exact path
zipserver extract --key zips/my_file.zip --prefix extracted/ \
  --only-file "readme.txt" --only-file "images/logo.png"

# Force uncompressed extraction, ignoring the target's compression config
zipserver extract --key zips/my_file.zip --prefix extracted/ \
  --target s3backup --disable-compression
```

**HTTP API:**
```bash
curl "http://localhost:8090/extract?key=zips/my_file.zip&prefix=extracted"

# With a target storage and file filter
curl "http://localhost:8090/extract?key=zips/my_file.zip&prefix=extracted&target=s3backup&filter=assets/**/*.png"

# Extract specific files by exact path
curl "http://localhost:8090/extract?key=zips/my_file.zip&prefix=extracted&only_files[]=readme.txt&only_files[]=images/logo.png"

# Force uncompressed extraction, ignoring the target's compression config
curl "http://localhost:8090/extract?key=zips/my_file.zip&prefix=extracted&target=s3backup&disableCompression=true"
```

Note: `--filter` (glob pattern) and `--only-file` (exact paths) are mutually exclusive.

The `--disable-compression` flag (CLI) / `disableCompression=true` parameter (HTTP) forces files to be stored uncompressed even when the target has compression enabled. This is primarily useful for debugging.

### HTML Footer Injection

When extracting HTML games or web content, you can inject an HTML snippet at the end of all `index.html` files. This is useful for adding analytics, scripts, or other content without post-processing.

**CLI:**
```bash
zipserver extract --key zips/game.zip --prefix games/123/ \
  --html-footer '<script src="/analytics.js"></script>'
```

**HTTP API:**
```bash
# Use POST for long footer content
curl -X POST "http://localhost:8090/extract" \
  -d "key=zips/game.zip" \
  -d "prefix=games/123/" \
  -d "html_footer=<script src=\"/analytics.js\"></script>"
```

**Behavior:**
- Matches `index.html` files case-insensitively (e.g., `INDEX.HTML`, `Index.Html`)
- Injects into all `index.html` files, including nested ones (e.g., `subdir/index.html`)
- Skips compressed files (gzip/brotli) since appending to compressed streams would corrupt them
- The response includes `"Injected": true` for each file that received the footer

## Copy

Copy a file from primary storage to a target storage, or to a different key within primary storage.

**CLI:**
```bash
# Copy to a target storage
zipserver copy --key path/to/file.zip --target s3backup

# Copy to a different key within primary storage (rename/move)
zipserver copy --key path/to/file.zip --dest-key archive/file.zip

# Copy to target storage with a different destination key
zipserver copy --key path/to/file.zip --target s3backup --dest-key renamed.zip

# With HTML footer injection
zipserver copy --key games/123/index.html --target s3backup \
  --html-footer '<script src="/analytics.js"></script>'

# Strip Content-Disposition header (allow inline rendering instead of download)
zipserver copy --key uploads/game.html --dest-key html5games/123/index.html \
  --strip-content-disposition

# Report metadata detected from the file's leading bytes
zipserver copy --key uploads/game.swf --target s3backup --sniff
```

**HTTP API:**
```bash
# Sync mode (waits for completion)
curl "http://localhost:8090/copy?key=path/to/file.zip&target=s3backup"

# Copy within primary storage to a different key
curl "http://localhost:8090/copy?key=path/to/file.zip&dest_key=archive/file.zip"

# Copy to target with different destination key
curl "http://localhost:8090/copy?key=path/to/file.zip&target=s3backup&dest_key=renamed.zip"

# Async mode (returns immediately, notifies callback when done)
curl "http://localhost:8090/copy?key=path/to/file.zip&target=s3backup&callback=http://example.com/done"

# Hybrid mode (waits up to sync_timeout ms, then falls back to async + callback)
curl "http://localhost:8090/copy?key=path/to/file.zip&target=s3backup&callback=http://example.com/done&sync_timeout=500"

# With HTML footer injection
curl -X POST "http://localhost:8090/copy" \
  -d "key=games/123/index.html" \
  -d "target=s3backup" \
  -d "html_footer=<script src=\"/analytics.js\"></script>"

# Strip Content-Disposition header (allow inline rendering instead of download)
curl "http://localhost:8090/copy?key=uploads/game.html&dest_key=html5games/123/index.html&strip_content_disposition=true"
```

Either `target` or `dest_key` (or both) must be provided. When copying within the same storage (no `target`), `dest_key` must differ from `key`.

When using `sync_timeout`, you must also provide `callback`. If the copy finishes within `sync_timeout` (milliseconds), the response is synchronous success and no callback is sent. If it exceeds the timeout, the response is async (`{"Processing": true, "Async": true}`) and the callback is sent when the copy completes.

### HTML Footer Injection for Copy

When copying files, you can inject an HTML snippet at the end of the file using the `html_footer` parameter.

- Skips files with `Content-Encoding` set (e.g., gzip/brotli) to avoid corruption
- The response includes `"Injected": true` when footer was appended

### Metadata Sniffing for Copy

With `sniff=true` (CLI: `--sniff`), the first 1 KB of the file is inspected while it is copied and anything recognized is returned in a `Metadata` object. Unrecognized formats omit the field; malformed input is never an error, it just yields fewer fields. Files stored with `Content-Encoding: gzip` or `br` are decoded before inspection; other encodings are not sniffed. Callback requests carry `Metadata` as a JSON encoded form value.

Recognized formats:

| Format | Fields |
| --- | --- |
| SWF (`FWS`, `CWS`, `ZWS`) | `Format: "swf"`, `Version`, `Compression` (`zlib` or `lzma`, omitted when uncompressed), `Width` and `Height` in pixels (omitted for lzma or when the header is unreadable) |

```json
{"Success": true, "Key": "html/123/game.swf", "Size": 1266442, "Md5": "...", "Metadata": {"Format": "swf", "Version": 15, "Compression": "zlib", "Width": 480, "Height": 320}}
```

## Delete

Delete files from a target storage.

**CLI:**
```bash
zipserver delete --key file1.zip --key file2.zip --target s3backup
```

**HTTP API:**
```bash
# Sync mode (waits for completion)
curl -X POST "http://localhost:8090/delete" \
  -d "keys[]=file1.zip" \
  -d "keys[]=file2.zip" \
  -d "target=s3backup"

# Async mode (returns immediately, notifies callback when done)
curl -X POST "http://localhost:8090/delete" \
  -d "keys[]=file1.zip" \
  -d "keys[]=file2.zip" \
  -d "target=s3backup" \
  -d "callback=http://example.com/done"
```

## Peek

Read the first logical bytes of an already-stored object. This is useful for inspecting extracted files that may be stored with `Content-Encoding: gzip`; peek decodes supported content encodings before collecting bytes.

**HTTP API:**
```bash
# Read the first 4096 logical bytes
curl "http://localhost:8090/peek?target=production&key=games/example/index.html"

# Override the byte count
curl "http://localhost:8090/peek?target=production&key=games/example/index.html&bytes=1024"
```

Parameters:

| Parameter | Description | Default |
| --- | --- | --- |
| `key` | Storage key to read. | required |
| `target` | Optional storage target. If omitted, reads from the primary bucket. | |
| `bytes` | Number of bytes to return, capped by `MaxPeekBytes`. | `4096` |

Objects with `Content-Encoding: gzip` are decoded before bytes are returned. Unsupported encodings return an error.

**CLI:**
```bash
# Raw bytes go to stdout; metadata (content type, encoding, size) goes to stderr
zipserver peek --key games/example/index.html --target production > index.html

# Override the byte count
zipserver peek --key games/example/index.html --bytes 1024
```

## List

List files in a zip archive without extracting. Returns JSON with filenames and uncompressed sizes.

**CLI:**
```bash
# From storage (uses efficient range requests - only reads zip metadata)
zipserver list --key zips/my_file.zip

# From URL (downloads entire file)
zipserver list --url https://example.com/file.zip

# From local file
zipserver list --file ./local.zip
```

When using `--key`, zipserver uses HTTP range requests to read only the zip's central directory (typically < 1% of the file size). This significantly reduces bandwidth and storage operation costs for large zip files.

**HTTP API:**
```bash
curl "http://localhost:8090/list?key=zips/my_file.zip"
```

The HTTP API also uses range requests when listing by key.

## Slurp

Download a file from a URL and store it in storage.

**CLI:**
```bash
# Store in primary storage
zipserver slurp --url https://example.com/file.zip --key uploads/file.zip

# Store in a target storage
zipserver slurp --url https://example.com/file.zip --key uploads/file.zip --target s3backup
```

**HTTP API:**
```bash
curl "http://localhost:8090/slurp?url=https://example.com/file.zip&key=uploads/file.zip"

# With target storage
curl "http://localhost:8090/slurp?url=https://example.com/file.zip&key=uploads/file.zip&target=s3backup"
```

## Testzip (Local)

Extract and serve a local zip file via HTTP for debugging:

```bash
zipserver testzip ./my_file.zip

# With filtering
zipserver testzip ./my_file.zip --filter "*.png"
zipserver testzip ./my_file.zip --only-file "readme.txt"

# With HTML footer injection
zipserver testzip ./my_file.zip --html-footer '<script>console.log("test")</script>'
```

## Storage Targets

The top-level storage settings in `zipserver.json` (for example
`PrivateKeyPath`, `ClientEmail`, `Bucket`) define the primary/source storage
used for reads and default writes. You can also configure additional storage
targets (S3 or GCS) for `copy`, `delete`, `extract`, and `slurp` operations.
When a target is specified (for example `--target s3backup` or
`target=s3backup`), reads still come from the primary/source storage and writes
go to the target bucket. Targets marked `Readonly` cannot be written to.

Example target entries:

```json
{
  "StorageTargets": [
    {
      "Name": "s3backup",
      "Type": "S3",
      "S3AccessKeyID": "...",
      "S3SecretKey": "...",
      "S3Endpoint": "s3.amazonaws.com",
      "S3Region": "us-east-1",
      "Bucket": "my-backup-bucket"
    },
    {
      "Name": "gcsbackup",
      "Type": "GCS",
      "GCSPrivateKeyPath": "/path/to/target/key.pem",
      "GCSClientEmail": "target-service@project.iam.gserviceaccount.com",
      "Bucket": "my-gcs-backup-bucket",
      "ExtractPrefix": "public",
      "CompressEnabled": true,
      "CompressExtensions": [".html", ".js", ".css", ".svg", ".wasm"],
      "CompressMinSize": 1024,
      "CompressLevel": 5
    }
  ]
}
```

## Callbacks (Async Mode)

Some HTTP handlers support callbacks to notify your application when long-running operations complete. This allows you to immediately return a response to the client while the operation continues in the background.

### Supported Handlers

| Endpoint | Parameter | Sync Mode Available |
|----------|-----------|---------------------|
| `/extract` | `async` | Yes (omit `async` for sync) |
| `/slurp` | `async` | Yes (omit `async` for sync) |
| `/copy` | `callback` | Yes (omit `callback` for sync) |
| `/delete` | `callback` | Yes (omit `callback` for sync) |

### How It Works

1. Provide a callback URL via the `async` or `callback` parameter
2. The server immediately returns `{"Processing": true, "Async": true}`
3. The operation runs in the background
4. On completion, the server POSTs the result to your callback URL

The callback is sent as a POST request with `Content-Type: application/x-www-form-urlencoded`.

### Fire-and-Forget Mode

For `/copy` and `/delete`, you can use `callback=-` to run the operation asynchronously without receiving a callback notification. This is useful when you want to trigger an operation but don't need to know when it completes.

```bash
# Delete files asynchronously without callback
curl -X POST "http://localhost:8090/delete" -d "keys[]=file.zip" -d "callback=-"
```

### Callback Response Fields

**On success**, callbacks include `Success=true` plus operation-specific fields:

| Endpoint | Success Fields |
|----------|----------------|
| `/extract` | `ExtractedFiles[N][Key]`, `ExtractedFiles[N][Size]`, `ExtractedFiles[N][Injected]` (if html_footer was applied) for each file |
| `/slurp` | (none beyond `Success=true`) |
| `/copy` | `Key`, `Duration`, `Size`, `Md5`, `Injected` (if html_footer was applied) |
| `/delete` | `TotalKeys`, `DeletedKeys`, `Errors` (JSON array if any) |

**On error**, callbacks include:

| Endpoint | Error Fields |
|----------|--------------|
| `/extract` | `Type=ExtractError`, `Error=<message>` |
| `/slurp` | `Type=SlurpError`, `Error=<message>` |
| `/copy` | `Success=false`, `Error=<message>` |
| `/delete` | `Success=false`, `Error=<message>` |

### Examples

**Extract with callback:**
```bash
curl "http://localhost:8090/extract?key=zips/my_file.zip&prefix=extracted&async=http://example.com/extract-done"
```

**Slurp with callback:**
```bash
curl "http://localhost:8090/slurp?url=https://example.com/file.zip&key=uploads/file.zip&async=http://example.com/slurp-done"
```

### Delivery and Retries

A callback attempt counts as delivered only when your endpoint responds with
a 2xx status. Any other outcome (connection failure, timeout, or non-2xx
response) is retried on a backoff schedule, configurable via
`CallbackRetryDelays` in the config:

```json
{
  "CallbackRetryDelays": ["5s", "30s", "2m", "10m"]
}
```

The values above are the default: one initial attempt plus one retry per
entry (5 attempts over ~13 minutes). Set an explicit empty list (`[]`) to
disable retries. Each individual attempt is bounded by
`AsyncNotificationTimeout` (default 5s).

Your callback endpoint must be idempotent: a callback is re-sent whenever the
server can't observe a 2xx, so a receiver that processes the request but
responds slowly or with an error status will see the same callback again.
Retried callbacks can also arrive late or out of order relative to callbacks
from other operations.

Pending callbacks are held in memory only — they don't survive a server
restart, and a callback that still fails after the last retry is dropped (the
final response body is logged). Callers should keep their own deadline for
jobs whose callback never arrives. Callbacks currently retrying are visible
at `/status` under `pending_callbacks` (URLs shown with query strings
stripped), and retry volume is exposed at `/metrics`:

- `zipserver_callback_failures_total` — failed delivery attempts
- `zipserver_callback_retries_total` — attempts that were rescheduled for retry
- `zipserver_callback_permanent_failures_total` — callbacks dropped after exhausting all retries

### Notes

- Operations that are already in progress for the same key return `{"Processing": true}` without the `Async` field
- For `/copy`, `sync_timeout` (milliseconds) enables a hybrid mode: the server waits up to that duration before switching to async and notifying the callback. If it completes within the timeout, no callback is sent.

## GCS Authentication and Permissions

The key file in your config should be the PEM-encoded private key for a service
account which has permissions to view and create objects on your chosen GCS
bucket.

The bucket needs correct access settings:

- Public access must be enabled, not prevented.
- Access control should be set to fine-grained ("legacy ACL"), not uniform.

## Systemd Integration

Zipserver supports systemd's sandboxing features through environment variables:

| Variable | Purpose | Systemd Directive |
|----------|---------|-------------------|
| `RUNTIME_DIRECTORY` | Temp directory for zip extraction (instead of `./zip_tmp`) | `RuntimeDirectory=` |
| `CREDENTIALS_DIRECTORY` | Resolves credential paths like `PrivateKeyPath` | `LoadCredential=` |
| `ZIPSERVER_TMP_DIR` | Custom temp directory (takes precedence over `RUNTIME_DIRECTORY`) | - |

### Credential Resolution

When `CREDENTIALS_DIRECTORY` is set, zipserver checks this directory first when loading credential files (e.g., `PrivateKeyPath`, `GCSPrivateKeyPath`). This allows your config to use relative paths like `"PrivateKeyPath": "secret/storage.pem"` while systemd loads the actual file via `LoadCredential=`.

### Graceful Shutdown

On `SIGTERM` or `SIGINT` the server stops accepting connections and waits for
in-flight requests, async jobs, and pending callbacks to finish before
exiting. The wait is capped by `ShutdownTimeout` in the config (default
`10m`); anything still running at the deadline is abandoned. A second signal
kills the process immediately.

Set `TimeoutStopSec=` on the unit to a value larger than `ShutdownTimeout`,
otherwise systemd sends `SIGKILL` after its default 90 seconds and aborts
work in progress.

### Socket Activation

With systemd socket activation, connections that arrive during a restart
queue instead of being refused. Zipserver serves on the inherited socket when
one is passed and binds `--listen` otherwise.

```ini
# /etc/systemd/system/zipserver.socket
[Socket]
ListenStream=127.0.0.1:8090
# Connections that arrive during a restart wait here
Backlog=1024

[Install]
WantedBy=sockets.target
```

Add `Requires=zipserver.socket` and `After=zipserver.socket` to the service
unit, then enable the socket. `--listen` is ignored while the socket is in
use; startup logs `Listening on inherited socket` to confirm.

```bash
systemctl enable --now zipserver.socket
systemctl restart zipserver.service
```

### Example Hardened Unit File

```ini
[Unit]
Description=zipserver
After=network.target
# Optional, see Socket Activation
Requires=zipserver.socket
After=zipserver.socket

[Service]
User=myuser

# Load credentials to /run/credentials/zipserver/
LoadCredential=zipserver.json:/path/to/config/zipserver.json
LoadCredential=storage.pem:/path/to/credentials/storage.pem

ExecStart=/usr/local/bin/zipserver --config=${CREDENTIALS_DIRECTORY}/zipserver.json

# Temp directory for zip extraction
RuntimeDirectory=zipserver
RuntimeDirectoryMode=0700

# Must exceed ShutdownTimeout so in-flight jobs finish before SIGKILL
TimeoutStopSec=11min

# Filesystem restrictions
ProtectSystem=strict
ProtectHome=tmpfs
BindReadOnlyPaths=/usr/local/bin/zipserver
PrivateTmp=true

# Network
RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX

# Privilege restrictions
NoNewPrivileges=true
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectControlGroups=true
ProtectKernelLogs=true
CapabilityBoundingSet=
AmbientCapabilities=

# System call filtering
SystemCallArchitectures=native
SystemCallFilter=@system-service
SystemCallFilter=~@privileged @resources

# Memory protections
MemoryDenyWriteExecute=true

[Install]
WantedBy=multi-user.target
```

**Notes:**

- `ProtectHome=tmpfs` combined with `BindReadOnlyPaths=` allows exposing only the binary while hiding home directories
- Use `systemd-analyze security zipserver.service` to check the security score
- The `RuntimeDirectory` is automatically cleaned up when the service stops
