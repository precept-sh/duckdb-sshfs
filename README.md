# DuckDB SSHFS Extension

A DuckDB extension that enables reading and writing files over SSH/SFTP with support for streaming multipart uploads.

Coded almost exclusively with Claude Code but tested manually

## Features

- **Streaming Uploads**: Write data directly from DuckDB to remote servers via SSH
- **Multipart Support**: Automatically chunks large files for efficient transfer
- **Persistent Connections**: Maintains SSH connections to minimize handshake overhead
- **Authentication**: Supports both SSH key and password authentication

## Installation

### Prerequisites

- DuckDB (development headers)
- CMake 3.5 or higher
- libssh2
- OpenSSL

### Build from Source

```bash
git clone https://github.com/yourusername/duckdb-sshfs.git
cd duckdb-sshfs
mkdir build && cd build
cmake ..
make
```

## Usage

### Basic Example

```sql
-- Load the extension
INSTALL sshfs FROM community;
LOAD sshfs;

-- Create a secret for authentication with host alias and scope
CREATE SECRET ssh_storage (
    TYPE SSH,
    USERNAME 'u123456',
    KEY_PATH '/Users/' || getenv('USER') || '/.ssh/storagebox_key',
    -- Or use: PASSWORD 'password'
    PORT 23,
    HOST 'storagebox',
    HOSTNAME 'u123456.your-storagebox.de',
    SCOPE 'ssh://storagebox'
);

-- Write data to remote server using the host alias
COPY (SELECT * FROM large_table)
TO 'ssh://storagebox:~/data.csv';

-- Read data from remote server
SELECT * FROM 'ssh://storagebox:~/data.csv';
```

### URL Format

```text
ssh://[username@]hostname[:port]/path/to/file
sshfs://[username@]hostname[:port]/path/to/file
sftp://[username@]hostname[:port]/path/to/file
```

All three prefixes (`ssh://`, `sshfs://`, `sftp://`) are supported and behave identically. Username is optional in the URL - it can be provided via a secret instead:

```sql
-- With username in URL
COPY data TO 'ssh://user@host/path/file.csv';

-- Without username in URL (provided via secret)
CREATE SECRET ssh_creds (TYPE SSH, USERNAME 'user', KEY_PATH '~/.ssh/id_rsa');
COPY data TO 'ssh://host/path/file.csv';
```

### SSH Config Support

The extension automatically reads SSH config files (`~/.ssh/config` and `/etc/ssh/ssh_config`) to resolve host aliases and default connection parameters. This allows you to use familiar SSH aliases without creating DuckDB secrets.

#### Example SSH Config

Add to `~/.ssh/config`:

```text
Host storagebox
    HostName u123456.your-storagebox.de
    User u123456
    Port 23
    IdentityFile ~/.ssh/storagebox_key
```

#### Usage with SSH Config

```sql
LOAD sshfs;

-- Option 1: Use SSH config for everything (key-based auth)
-- No secret needed if SSH key is configured
SELECT * FROM 'sftp://storagebox/data.parquet';

-- Option 2: Use SSH config + secret for password auth
CREATE SECRET storagebox_pwd (
    TYPE SSH,
    PASSWORD 'your-password',
    SCOPE 'sftp://storagebox'
);

SELECT * FROM 'sftp://storagebox/data.parquet';

-- Option 3: Override SSH config settings with secret
CREATE SECRET storagebox_custom (
    TYPE SSH,
    PASSWORD 'your-password',
    PORT 22,  -- Override port from SSH config
    SCOPE 'sftp://storagebox'
);

SELECT * FROM 'sftp://storagebox/data.parquet';
```

#### Configuration Precedence

When resolving connection parameters, the extension follows this precedence (highest to lowest):

1. **URL parameters**: `sftp://user@host:2222/path`
2. **DuckDB secret**: `CREATE SECRET ... (USERNAME 'user', PORT 2222)`
3. **SSH config**: `~/.ssh/config` settings for the host alias
4. **Defaults**: Standard SSH defaults (port 22, etc.)

This means you can:

- Define common settings in SSH config
- Override specific values in secrets when needed
- Use URL parameters for one-off connections

#### Supported SSH Config Keywords

- `Host`: Alias pattern (supports wildcards like `*.example.com`)
- `HostName`: Actual hostname to connect to
- `User`: Username for authentication
- `Port`: SSH port number
- `IdentityFile`: Path to private key file
- `Include`: Include other SSH config files

### Secrets per address, and key passphrases

A secret is found by the URL's address. A secret scoped to `[user@]host[:port]/` (the trailing slash ends the address)
is used for that user and port on that host only, and wins over one scoped to the host alone. A user name with `@`, `:`
or `/` in it is written percent-encoded (`user%40example.com`) in the URL and in the scope.

```sql
CREATE SECRET alice (TYPE SSH, USERNAME 'alice', KEY_PATH '~/.ssh/alice', PASSPHRASE 'its passphrase',
                     SCOPE 'sshfs://alice@files.example.com:22/');
CREATE SECRET bob (TYPE SSH, USERNAME 'bob', PASSWORD 'secret', SCOPE 'sshfs://bob@files.example.com:22/');

SELECT * FROM 'sshfs://alice@files.example.com:22/data.csv';  -- alice's secret
SELECT * FROM 'sshfs://bob@files.example.com:22/data.csv';    -- bob's secret
```

`PASSPHRASE` decrypts a private key that has one. `duckdb_secrets()` shows it, like `PASSWORD`, as redacted.

A read-only handle keeps a 4 MiB read-ahead buffer. It compares the file's size and modification time with what the
buffer holds each time it refills (and, at most once a second, when it serves bytes it served before). A file replaced
or rewritten while the handle is open drops the buffer and the read handle, and the next read opens the file as it is now.

### SSH Agent Support

The extension automatically uses SSH agent for authentication if the `SSH_AUTH_SOCK` environment variable is set. This allows you to use keys loaded in your SSH agent without specifying them in secrets or config files.

#### Authentication Priority

The extension tries authentication methods in this order:

1. **SSH Agent**: If `SSH_AUTH_SOCK` is set, tries all identities from the agent
2. **Key File**: If `KEY_PATH` is specified in secret or SSH config
3. **Password**: If `PASSWORD` is specified in secret

#### Example: SSH Agent Authentication

```bash
# Add your key to SSH agent
ssh-add ~/.ssh/storagebox_key

# Verify key is loaded
ssh-add -l
```

```sql
LOAD sshfs;

-- Option 1: SSH agent only (no secret needed if username in SSH config)
SELECT * FROM 'sftp://storagebox/data.parquet';

-- Option 2: SSH agent with username in secret
CREATE SECRET storagebox_agent (
    TYPE SSH,
    USERNAME 'u123456',
    SCOPE 'sftp://u123456.your-storagebox.de'
);

SELECT * FROM 'sftp://u123456.your-storagebox.de/data.parquet';
```

#### Benefits of SSH Agent

- **Security**: Keys remain in the agent; not exposed to applications
- **Convenience**: No need to specify key paths in every secret
- **Multiple identities**: Agent automatically tries all loaded keys
- **Centralized management**: Use `ssh-add` to manage keys for all applications

#### Troubleshooting

If SSH agent authentication isn't working:

```bash
# Check if SSH agent is running
echo $SSH_AUTH_SOCK

# List loaded identities
ssh-add -l

# Start SSH agent if needed (bash/zsh)
eval $(ssh-agent)

# Add your key
ssh-add ~/.ssh/your_key
```

### Configuration Options

- `sshfs_chunk_size_mb`: Chunk size in MB for uploads (default: 50)
- `sshfs_timeout_seconds`: Connection timeout in seconds (default: 300)
- `sshfs_max_retries`: Maximum connection retry attempts (default: 3)
- `sshfs_initial_retry_delay_ms`: Initial retry delay in ms with exponential backoff (default: 1000)
- `sshfs_max_concurrent_uploads`: Max parallel chunk uploads (default: 2)
- `ssh_keepalive`: Keepalive interval in seconds, 0 to disable (default: 60)
- `sshfs_strict_crypto`: Restrict SSH to non-NIST algorithms only (default: false)
- `sshfs_read_call_kb`: Size in KiB of one libssh2 read call, 4 to 8192 (default: 2048). libssh2 keeps four calls in flight, so a read carries 4x this per round trip (at most 8 MiB); the old 256 KiB calls carried 1 MiB, which on a 24 ms link is about 33 MB/s per file
- `sshfs_prefetch_sessions`: Extra SFTP connections that prefetch a big file into its tee copy, 0 to turn prefetch off (default: 4, at most 8: more connections got past a server's login limit but ran slower)
- `sshfs_prefetch_min_size_mb`: Smallest file, in MB, that is prefetched (default: 64)
- `sshfs_prefetch_chunk_kb`: Size in KiB of the range one prefetch connection fetches at a time, 64 or more (default: 8192)
- `sshfs_prefetch_attempts`: Tries of one prefetch chunk, each on a fresh connection, before the read fails (default: 3)
- `sshfs_debug_logging`: Enable debug logging (default: false)
- `sshfs_tee`: Register a local copy that the first read of a remote file writes as it goes (see below)

#### Tee: a local copy written by the first read

`SET GLOBAL sshfs_tee = '<copy path><TAB><sshfs url><TAB><size>'` registers `<copy path>` as the local copy of the remote file at `<sshfs url>`, which is `<size>` bytes. Nothing is transferred by the `SET`. A read of `<copy path>` (by any connection of the database, with any reader: `read_csv`, `read_parquet`, a compressed or zip file) takes the ranges the copy already holds from the local file and fetches the rest from the remote, writing every range it fetches (the 4 MiB read-ahead windows too) into the copy at its own offset, whatever order the reader asks in. So the first pass over the file costs what a read of the remote costs, and a pass after it costs only the ranges the first did not reach. A first read that stops early (a `LIMIT`, an error) leaves a partial copy that the next read fills in as it reads; a read never sees a short file.

The bytes go to `<copy path>.partial` (0600); each range fetched is also appended to `<copy path>.ranges` as a `<start> <end>` line (half-open). When the ranges cover the whole file, `.partial` is renamed to `<copy path>`: there is no file of that name before that, and once it exists a read of it is a plain local read. Registrations end with the database.

#### Parallel prefetch of a big file

One SFTP stream is limited by the round-trip time, not by the link: it carries a fixed number of bytes per round trip. A read of a file that has a tee copy (above) and is at least `sshfs_prefetch_min_size_mb` (64 MB) long is therefore helped by `sshfs_prefetch_sessions` (4) extra SFTP connections, each its own login. They fetch the chunks of `sshfs_prefetch_chunk_kb` (8 MiB) just ahead of the reader and write them into the copy's sparse `.partial` file at their own offsets; the copy's map of fetched ranges is the high-water mark. The reader takes what the copy holds, waits when a helper has the chunk it needs, and fetches a chunk itself when no helper has it, so the connections only add to what one stream does. A plain, gzip or zip file all read sequentially through the same handle, so all of them gain.

- **A file read once (no tee).** The same helpers prefetch it into a window in memory instead of a copy: `2 x sshfs_prefetch_sessions` chunks (64 MiB with the defaults of 4 sessions and 8 MiB chunks) from the reader's chunk on. The reader takes the chunks in order and drops each as it passes it; a seek frees what is no longer near the reader. Everything below (start, refused logins, retries, stopping on close or a `LIMIT`, a changed file) holds for it too.
- **When it starts.** After the handle has read one chunk in a row from the remote. A reader that seeks (a Parquet footer, a zip's directory) pauses the helpers until it reads in order again, and a handle that closes after a sniffing read starts nothing.
- **Window.** The helpers run a few chunks ahead of the reader (at first one per session, growing by one each time the reader catches up, to four per session). Memory holds only the pieces in flight (1 MiB per helper plus libssh2's read-ahead); the bytes ahead of the reader wait on disk, in the copy the run keeps anyway. A read that stops early (a `LIMIT`) has fetched at most that window past where it stopped, and closing the handle stops the helpers and closes their connections.
- **Servers that refuse.** A login a server refuses (`MaxStartups`, a per-user session cap) just leaves that helper out: the read goes on with the sessions that came up, down to the one connection of before.
- **Failures.** A chunk whose read fails is tried again on a fresh connection, up to `sshfs_prefetch_attempts` times; then the read fails with the byte range and the last error. A file that changed on the server (size or modification time) fails the read, as the tee already does.
- **Debugging.** `sshfs_debug_logging` prints, when the handle closes, how many sessions connected, the bytes each fetched, how often the reader waited, the retries, and how far past the reader the helpers had fetched.

#### Strict Crypto Mode

When `sshfs_strict_crypto` is enabled, only non-NIST cryptographic algorithms are used for SSH negotiation:

```sql
SET sshfs_strict_crypto = true;
```

**KEX (Key Exchange):** curve25519-sha256, DH group14-sha256, group-exchange-sha256, group16-sha512, group18-sha512

**Host Key:** ssh-ed25519, rsa-sha2-256, rsa-sha2-512

**Removed:** ecdh-sha2-nistp256/384/521, ecdsa-sha2-nistp256/384/521, diffie-hellman-group14-sha1, ssh-rsa

This is useful if you want to avoid NIST curves (which have theoretical concerns due to NSA involvement in their design) or legacy algorithms. Note that enabling this may prevent connections to servers that only support NIST algorithms.

## Server Compatibility

The extension automatically detects and supports two types of SSH/SFTP servers:

### Full SSH Servers (with command execution)

Servers that support both SFTP protocol **and** SSH command execution (like `dd`, `mkdir -p`, `truncate`).

#### Example: Hetzner Storage Box on Port 23

```sql
CREATE SECRET hetzner_ssh (
    TYPE SSH,
    USERNAME 'u123456',
    PASSWORD 'your-password',
    PORT 23,  -- Full SSH support on port 23
    HOSTNAME 'u123456.your-storagebox.de'
);
```

**Operations:**

- ✅ Directory creation: Uses `mkdir -p` command (faster)
- ✅ File reads: Uses `dd` command for efficient random access (~115ms for small reads)
- ✅ File writes: Uses SFTP protocol
- ✅ File truncate: Uses `truncate` command
- ✅ Directory removal: Uses `rmdir` command

### SFTP-Only Servers (without command execution)

Servers that only support the SFTP protocol without SSH command execution capability.

#### Example: Hetzner Storage Box on Port 22

```sql
CREATE SECRET hetzner_sftp (
    TYPE SSH,
    USERNAME 'u123456',
    PASSWORD 'your-password',
    PORT 22,  -- SFTP-only on port 22
    HOSTNAME 'u123456.your-storagebox.de'
);
```

**Operations:**

- ✅ Directory creation: Uses SFTP `mkdir` recursively
- ✅ File reads: Uses SFTP `read` with seeking (~195ms for small reads)
- ✅ File writes: Uses SFTP protocol
- ✅ File truncate: Uses SFTP `fsetstat`
- ✅ Directory removal: Uses SFTP `rmdir`

### Automatic Detection

The extension automatically detects server capabilities when connecting:

```text
[DETECT] Server supports SSH command execution        # Full SSH server
[DETECT] Server does not support command execution     # SFTP-only server
```

**No configuration needed!** The extension automatically uses the most efficient method available for each server.

### Performance Comparison

For small file operations on Hetzner Storage Box:

| Operation | Full SSH (Port 23) | SFTP-Only (Port 22) | Difference |
|-----------|-------------------|---------------------|------------|
| Read 53 bytes | 115ms (dd command) | 195ms (SFTP read) | ~40% slower |
| Directory creation | Fast (mkdir -p) | Slightly slower (recursive SFTP mkdir) | Minimal |
| Large file reads/writes | Similar performance (both use SFTP) | Similar performance | Negligible |

**Recommendation:** Use port 23 (full SSH) for Hetzner Storage Boxes when available for better read performance. Port 22 (SFTP-only) works perfectly but reads are slightly slower.

## How It Works

1. **Data Generation**: DuckDB generates data and writes it to the SSHFS file handle
2. **Buffering**: Data accumulates in memory until reaching the chunk size threshold
3. **Chunk Upload**: Each chunk is uploaded to the server as a temporary file
4. **Assembly**: chunks are appended to each other with the `LIBSSH2_FXF_APPEND` on the server side.
5. **Cleanup**: Temporary chunk files are removed from the server

## Development

### Building with vcpkg

This extension uses vcpkg for dependency management (libssh2 and OpenSSL). The build process automatically handles vcpkg integration.

#### Development Prerequisites

- Git
- CMake 3.5+
- Ninja build system
- C++17 compatible compiler

#### Build Steps

1. **Clone the repository with submodules**

   ```bash
   git clone --recurse-submodules https://github.com/yourusername/duckdb-sshfs.git
   cd duckdb-sshfs
   ```

2. **Set up vcpkg**

   ```bash
   # Clone vcpkg (if not already done)
   git clone https://github.com/microsoft/vcpkg.git

   # Checkout the specific version used by DuckDB extension CI
   cd vcpkg
   git checkout 5e5d0e1cd7785623065e77eff011afdeec1a3574

   # Bootstrap vcpkg
   ./bootstrap-vcpkg.sh  # On macOS/Linux
   # OR
   .\bootstrap-vcpkg.bat  # On Windows

   cd ..
   ```

3. **Install dependencies**

   ```bash
   # vcpkg will automatically install libssh2 and openssl based on vcpkg.json
   ./vcpkg/vcpkg install --triplet=arm64-osx  # macOS ARM64
   # OR
   ./vcpkg/vcpkg install --triplet=x64-linux  # Linux x64
   # OR
   ./vcpkg/vcpkg install --triplet=x64-windows  # Windows x64
   ```

4. **Build the extension**

   ```bash
   # Set environment variables
   export GEN=ninja
   export VCPKG_TOOLCHAIN_PATH=$(pwd)/vcpkg/scripts/buildsystems/vcpkg.cmake
   export VCPKG_TARGET_TRIPLET=arm64-osx  # Or x64-linux, x64-windows, etc.

   # Build release version
   make release

   # The built extension will be at:
   # build/release/extension/sshfs/sshfs.duckdb_extension
   ```

### Testing

#### Run all tests

```bash
make test
```

#### Run specific test files

```bash
./build/release/test/unittest 'test/sql/sshfs/*'
```

#### Run SSHFS integration tests with Docker

```bash
# Start SSH test server
./scripts/run_sshfs_test_server.sh

# Set test environment variables
export SSHFS_TEST_SERVER_AVAILABLE=1
export SSHFS_TEST_USERNAME=duckdb_sshfs_user
export SSHFS_TEST_PORT=2222

# Run tests
./build/release/test/unittest 'test/sql/sshfs/*'

# Stop test server
./scripts/stop_sshfs_test_server.sh
```

### vcpkg Dependencies

The extension requires the following packages (defined in `vcpkg.json`):

- **libssh2**: SSH2 protocol implementation
- **openssl**: Cryptography and SSL/TLS toolkit

These are automatically installed when building with the vcpkg toolchain.

## Contributing

Contributions are welcome! This was created with Claude Code so using generative AI is most welcome.

## License

MIT License

## Related Projects

- [duckdb-webdav](https://github.com/yourusername/duckdb-webdav) - WebDAV extension for DuckDB
- [DuckDB](https://github.com/duckdb/duckdb) - The DuckDB database

## Support

For issues and questions, please open an issue on GitHub.
