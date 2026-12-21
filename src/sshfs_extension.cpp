#define DUCKDB_EXTENSION_MAIN

#include "sshfs_extension.hpp"
#include "duckdb.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "ssh_secrets.hpp"
#include "sshfs_filesystem.hpp"

namespace duckdb {

// The SSHFS filesystem of each database, so a setting can reach its own.
static std::mutex g_fs_mutex;
static std::unordered_map<const DatabaseInstance *, SSHFSFileSystem *> g_fs;

void ForgetSSHFSFileSystem(const SSHFSFileSystem *fs) {
  std::lock_guard<std::mutex> guard(g_fs_mutex);
  for (auto it = g_fs.begin(); it != g_fs.end();) {
    it = it->second == fs ? g_fs.erase(it) : std::next(it);
  }
}

// `SET sshfs_tee = '<copy path>\t<sshfs url>\t<size>'` registers a local copy
// of the remote file that the first read of <copy path> writes as it goes
// (sshfs_tee.hpp). The three fields are tab separated.
static void SetTee(ClientContext &context, SetScope scope, Value &parameter) {
  auto spec = parameter.ToString();
  if (spec.empty()) {
    return;
  }
  auto first = spec.find('\t');
  auto second = first == string::npos ? string::npos : spec.find('\t', first + 1);
  if (second == string::npos) {
    throw InvalidInputException(
        "sshfs_tee takes '<copy path>\\t<url>\\t<size>'");
  }
  SSHFSFileSystem *fs = nullptr;
  {
    std::lock_guard<std::mutex> guard(g_fs_mutex);
    auto found = g_fs.find(&DatabaseInstance::GetDatabase(context));
    fs = found == g_fs.end() ? nullptr : found->second;
  }
  if (!fs) {
    throw InvalidInputException("sshfs_tee: the sshfs extension is not loaded");
  }
  fs->RegisterTee(spec.substr(0, first),
                  spec.substr(first + 1, second - first - 1),
                  static_cast<idx_t>(std::stoull(spec.substr(second + 1))));
}

static void LoadInternal(ExtensionLoader &loader) {
  // Register SSHFS file system
  auto &db = loader.GetDatabaseInstance();
  auto &config = DBConfig::GetConfig(db);

  // Register SSHFS-specific configuration settings
  config.AddExtensionOption("sshfs_debug_logging",
                            "Enable debug logging for SSHFS operations",
                            LogicalType::BOOLEAN, Value(false));

  config.AddExtensionOption("sshfs_timeout_seconds",
                            "Timeout in seconds for SSH operations (default: "
                            "300 = 5 minutes)",
                            LogicalType::BIGINT, Value::BIGINT(300));

  config.AddExtensionOption(
      "sshfs_max_retries",
      "Maximum number of connection retry attempts (default: 3)",
      LogicalType::BIGINT, Value::BIGINT(3));

  config.AddExtensionOption(
      "sshfs_initial_retry_delay_ms",
      "Initial delay in milliseconds between retries, with exponential backoff "
      "(default: 1000)",
      LogicalType::BIGINT, Value::BIGINT(1000));

  config.AddExtensionOption(
      "sshfs_chunk_size_mb",
      "Chunk size in MB for uploads (default: 50MB, larger chunks may improve "
      "throughput but use more memory)",
      LogicalType::BIGINT, Value::BIGINT(50));

  config.AddExtensionOption(
      "sshfs_max_concurrent_uploads",
      "Maximum number of concurrent chunk uploads (default: 2, higher values "
      "may improve speed but use more connections)",
      LogicalType::BIGINT, Value::BIGINT(2));

  config.AddExtensionOption(
      "sshfs_read_call_kb",
      "Size in KiB of one libssh2 read call (default: 2048). libssh2 keeps 4x "
      "this in flight (at most 8 MiB), so a bigger call moves more bytes per "
      "round trip on a long link; 2048 is the most that helps.",
      LogicalType::BIGINT, Value::BIGINT(2048));

  config.AddExtensionOption(
      "sshfs_prefetch_sessions",
      "Extra SFTP connections that fetch a large file ahead of the reader into "
      "its tee copy (default: 4, 0 turns prefetch off). A server that refuses "
      "a login gets fewer, down to none.",
      LogicalType::BIGINT, Value::BIGINT(4));

  config.AddExtensionOption(
      "sshfs_prefetch_min_size_mb",
      "Smallest file in MB that is prefetched (default: 64): each connection "
      "costs about 20 round trips to open.",
      LogicalType::BIGINT, Value::BIGINT(64));

  config.AddExtensionOption(
      "sshfs_prefetch_chunk_kb",
      "Size in KiB of the range one prefetch connection fetches at a time "
      "(default: 8192). The window ahead of the reader is a few chunks, so "
      "this bounds what a read that stops early has fetched past it.",
      LogicalType::BIGINT, Value::BIGINT(8192));

  config.AddExtensionOption(
      "sshfs_prefetch_attempts",
      "Tries of one prefetch chunk, each on a fresh connection, before the "
      "read fails (default: 3).",
      LogicalType::BIGINT, Value::BIGINT(3));

  config.AddExtensionOption(
      "ssh_keepalive",
      "SSH keepalive interval in seconds (default: 60, set to 0 to disable). "
      "Prevents idle connection timeouts and improves performance.",
      LogicalType::BIGINT, Value::BIGINT(60));

  config.AddExtensionOption(
      "sshfs_strict_crypto",
      "Restrict SSH to non-NIST algorithms only (curve25519, ed25519, DH "
      "group14+). Removes ecdh-sha2-nistp*, ecdsa-sha2-nistp*, and legacy "
      "algorithms (default: false)",
      LogicalType::BOOLEAN, Value(false));

  config.AddExtensionOption(
      "sshfs_tee",
      "Register a local copy of a remote file that its first read writes as "
      "it goes: '<copy path>\\t<sshfs url>\\t<size>'. Reads of <copy path> "
      "take what the copy holds from it and the rest from the remote, "
      "writing it into the copy; the copy is the whole file once every range "
      "has been read.",
      LogicalType::VARCHAR, Value(""), SetTee);

  auto &fs = db.GetFileSystem();
  auto sshfs = make_uniq<SSHFSFileSystem>();
  {
    std::lock_guard<std::mutex> guard(g_fs_mutex);
    g_fs[&db] = sshfs.get();
  }
  fs.RegisterSubSystem(std::move(sshfs));

  // Register SSH secrets
  CreateSSHSecretFunctions::Register(loader);
}

void SshfsExtension::Load(ExtensionLoader &loader) { LoadInternal(loader); }

std::string SshfsExtension::Name() { return "sshfs"; }

std::string SshfsExtension::Version() const {
#ifdef EXT_VERSION_SSHFS
  return EXT_VERSION_SSHFS;
#else
  return "0.1.0";
#endif
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(sshfs, loader) { duckdb::LoadInternal(loader); }
}
