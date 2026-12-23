#include "sshfs_file_handle.hpp"
#include "duckdb/common/exception.hpp"
#include "ssh_helpers.hpp"
#include "sshfs_filesystem.hpp"
#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <sstream>
#include <thread>

namespace duckdb {

namespace {

// The tee's copy, as the prefetcher sees it.
class TeePrefetchSink final : public PrefetchSink {
public:
  explicit TeePrefetchSink(TeeCopy &tee) : tee(tee) {}
  uint64_t Size() override { return tee.size; }
  uint64_t CoveredEnd(uint64_t offset) override { return tee.CoveredEnd(offset); }
  uint64_t NextCoveredStart(uint64_t offset) override { return tee.NextCoveredStart(offset); }
  void Record(const char *src, size_t n, uint64_t offset) override { tee.Record(src, n, offset); }
  bool IsComplete() override { return tee.IsComplete(); }

private:
  TeeCopy &tee;
};

// One prefetch connection: its own SSH session (a login of its own) and a read handle kept open on the file.
class SFTPPrefetchSource final : public PrefetchSource {
public:
  SFTPPrefetchSource(SSHConnectionParams params_p, std::string path_p, idx_t size_p, bool check_mtime_p,
                     uint64_t mtime_p)
      : params(std::move(params_p)), path(std::move(path_p)), size(size_p), check_mtime(check_mtime_p),
        mtime(mtime_p) {}

  void Open() override {
    client = std::make_shared<SSHClient>(params);
    client->Connect();
    // The file must be the one the copy began from; the handle's own fetches check it again as they go.
    auto attrs = client->GetFileStats(path);
    if ((attrs.flags & LIBSSH2_SFTP_ATTR_SIZE) && attrs.filesize != size) {
      throw PrefetchFatalError(path + " changed on the server while its local copy was being written: it had " +
                               std::to_string(size) + " bytes and has " + std::to_string(attrs.filesize));
    }
    if (check_mtime && (attrs.flags & LIBSSH2_SFTP_ATTR_ACMODTIME) && attrs.mtime != mtime) {
      throw PrefetchFatalError(path + " changed on the server while its local copy was being written (its "
                                      "modification time moved)");
    }
    SSHClient::SFTPLease lease(*client);
    handle = libssh2_sftp_open(lease.Get(), path.c_str(), LIBSSH2_FXF_READ, 0);
    if (!handle) {
      throw IOException("Failed to open remote file for reading: %s (SFTP error %d)", path.c_str(),
                        static_cast<int>(libssh2_sftp_last_error(lease.Get())));
    }
    pos = 0;
  }

  size_t Read(char *dst, size_t n, uint64_t offset, uint64_t range_end) override {
    SSHClient::SFTPLease lease(*client);
    if (pos != offset) {
      libssh2_sftp_seek64(handle, offset);
      pos = offset;
    }
    // libssh2 asks for 4x the call size beyond the bytes it has returned. Near the end of the chunk the call shrinks, so
    // that read-ahead stops at the chunk's end: the next chunk is another connection's.
    const size_t max_call = std::min<size_t>(std::max<size_t>(params.read_call_size, 4096), 1024 * 1024);
    size_t total = 0;
    while (total < n) {
      const uint64_t left = range_end > offset + total ? range_end - (offset + total) : 0;
      const size_t call = std::min<size_t>(n - total, std::max<size_t>(std::min<size_t>(left / 4, max_call), 32 * 1024));
      ssize_t got = libssh2_sftp_read(handle, dst + total, call);
      if (got < 0) {
        throw IOException("Failed to read from SFTP file: %s (libssh2 error: %zd)", path.c_str(), got);
      }
      if (got == 0) {
        break;
      }
      total += static_cast<size_t>(got);
      pos += static_cast<size_t>(got);
    }
    return total;
  }

  void Close() override {
    // The read handle dies with its session.
    handle = nullptr;
    if (client) {
      client->Disconnect();
      client.reset();
    }
  }

private:
  SSHConnectionParams params;
  std::string path;
  idx_t size;
  bool check_mtime;
  uint64_t mtime;
  std::shared_ptr<SSHClient> client;
  LIBSSH2_SFTP_HANDLE *handle = nullptr;
  uint64_t pos = 0;
};

} // namespace

SSHFSFileHandle::SSHFSFileHandle(FileSystem &file_system, std::string path,
                                 FileOpenFlags flags,
                                 std::shared_ptr<SSHClient> client,
                                 const SSHConnectionParams &params)
    : FileHandle(file_system, path, flags), path(params.remote_path),
      ssh_client(std::move(client)), connection_params(params),
      chunk_size(params.chunk_size),
      max_concurrent_uploads(params.max_concurrent_uploads) {
  // Initialize write buffer
  write_buffer.reserve(chunk_size);

  if (flags.OpenForReading() && !flags.OpenForWriting()) {
    const char *ra = std::getenv("SSHFS_READAHEAD");
    readahead = ra ? static_cast<size_t>(std::strtoull(ra, nullptr, 10))
                   : DEFAULT_READAHEAD;
  }

  SSHFS_LOG("  [HANDLE] Created file handle for " << params.remote_path);
}

// Close the kept-open read handle under the session lease. A handle from an
// earlier session generation died with that session and is only dropped.
void SSHFSFileHandle::CloseReadHandle() {
  if (!read_handle) {
    return;
  }
  auto *handle = read_handle;
  read_handle = nullptr;
  try {
    SSHClient::SFTPLease lease(*ssh_client);
    if (read_handle_generation == ssh_client->generation.load()) {
      libssh2_sftp_close(handle);
    }
  } catch (...) {
  }
}

// Read n bytes at offset through the kept-open handle, in libssh2 reads of
// read_call_size bytes (sshfs_read_call_kb). Returns fewer than n only at EOF.
size_t SSHFSFileHandle::FetchRemote(char *dst, size_t n, idx_t offset, bool bounded) {
  const int MAX_RETRIES = 5;
  for (int attempt = 0;; attempt++) {
    try {
      SSHClient::SFTPLease lease(*ssh_client);
      LIBSSH2_SFTP *sftp = lease.Get();
      if (read_handle && read_handle_generation != ssh_client->generation.load()) {
        read_handle = nullptr;
      }
      if (!read_handle) {
        read_handle = libssh2_sftp_open(sftp, path.c_str(), LIBSSH2_FXF_READ, 0);
        if (!read_handle) {
          throw IOException("Failed to open remote file for reading: %s (SFTP error %d)",
                            path.c_str(), static_cast<int>(libssh2_sftp_last_error(sftp)));
        }
        read_handle_generation = ssh_client->generation.load();
        read_handle_pos = 0;
      }
      if (read_handle_pos != offset) {
        libssh2_sftp_seek64(read_handle, offset);
        read_handle_pos = offset;
      }
      // libssh2 keeps 4x the call size in flight (sftp.c, capped at 8 MiB),
      // so the call size sets how much one round trip carries.
      const size_t call_size = std::max<size_t>(connection_params.read_call_size, 4096);
      size_t total_read = 0;
      while (total_read < n) {
        // A bounded fetch keeps libssh2's read-ahead (4x the call) inside the range: past it is another connection's.
        const size_t call =
            bounded ? std::max(std::min<size_t>(32 * 1024, call_size), std::min((n - total_read) / 4, call_size))
                    : call_size;
        ssize_t nread = libssh2_sftp_read(read_handle, dst + total_read,
                                          std::min(n - total_read, call));
        if (nread < 0) {
          if (nread == LIBSSH2_ERROR_TIMEOUT || nread == LIBSSH2_ERROR_SOCKET_DISCONNECT ||
              nread == LIBSSH2_ERROR_SOCKET_SEND || nread == LIBSSH2_ERROR_SOCKET_RECV) {
            throw IOException("Transient SFTP error: %zd", nread);
          }
          throw IOException("Failed to read from SFTP file: %s (libssh2 error: %zd)",
                            path.c_str(), nread);
        } else if (nread == 0) {
          break;
        }
        total_read += nread;
        read_handle_pos += nread;
      }
      return total_read;
    } catch (const IOException &e) {
      bool is_transient = std::string(e.what()).find("Transient") != std::string::npos;
      if (!is_transient || attempt >= MAX_RETRIES) {
        throw;
      }
      read_handle = nullptr;
      ssh_client->Disconnect();
      std::this_thread::sleep_for(std::chrono::milliseconds(100 * (attempt + 1)));
      ssh_client->Connect();
    }
  }
}

// A file replaced or rewritten while this handle is open (a new file renamed
// over it, a producer appending) is not the file the buffer and the read
// handle hold: the read handle keeps the old file's inode and the buffer its
// bytes. Compare the file's size and modification time with what the first
// fetch saw; on a change drop both (and the cached stats DuckDB sizes the file
// by), so the next fetch opens the file as it is now. Caller holds ra_mutex.
void SSHFSFileHandle::DropReadAheadIfChanged() {
  LIBSSH2_SFTP_ATTRIBUTES now;
  try {
    now = ssh_client->GetFileStats(path);
  } catch (...) {
    return; // The fetch reports a file that cannot be read.
  }
  ra_checked_at = std::chrono::steady_clock::now();
  // A copy is the file it was begun from: a file that is not that size any
  // more would be spliced into it, so the read fails instead (the next run
  // copies the file as it is then).
  if (tee && (now.flags & LIBSSH2_SFTP_ATTR_SIZE) &&
      now.filesize != tee->size) {
    throw IOException("%s changed on the server while its local copy was being "
                      "written: it had %llu bytes and has %llu",
                      path, static_cast<unsigned long long>(tee->size),
                      static_cast<unsigned long long>(now.filesize));
  }
  if (!ra_stats_taken) {
    ra_stats = now;
    ra_stats_taken = true;
    return;
  }
  const bool size_changed = (now.flags & LIBSSH2_SFTP_ATTR_SIZE) &&
                            now.filesize != ra_stats.filesize;
  const bool time_changed = (now.flags & LIBSSH2_SFTP_ATTR_ACMODTIME) &&
                            now.mtime != ra_stats.mtime;
  if (!size_changed && !time_changed) {
    return;
  }
  if (tee) {
    throw IOException("%s changed on the server while its local copy was being "
                      "written (its modification time moved)",
                      path);
  }
  SSHFS_LOG("  [READ] " << path << " changed on the server: dropping the "
                       << "read-ahead buffer and the read handle");
  StopPrefetch(seq_end); // its window holds the bytes of the file that was
  CloseReadHandle();
  ra_len = 0;
  ra_stats = now;
  cached_file_stats = now;
  stats_cached = true;
}

// With a tee, the bytes a read needs come from the copy where it holds them
// and from the remote where it does not; each range fetched is written into
// the copy at its offset before it is used. The read-ahead buffer and a direct
// read both fetch through here, so every range fetched is held.
//
// Once a big file is being read in order (a chunk's worth in a row), helper
// connections fetch the chunks ahead of the reader into the copy (see
// sshfs_prefetch.hpp). The reader then takes what the copy holds, waits for a
// chunk a helper has, and fetches a chunk itself only when no helper has it.
size_t SSHFSFileHandle::FetchInto(char *dst, size_t n, idx_t offset) {
  if (!tee) {
    return FetchWindowed(dst, n, offset);
  }
  size_t total = 0;
  while (total < n && offset + total < tee->size) {
    idx_t at = offset + total;
    if (at != seq_end) {
      // A seek: the run of sequential reads starts again, and the helpers wait for the next one.
      seq_run = 0;
      if (prefetcher) {
        prefetcher->Pause();
      }
    }
    idx_t held_to = tee->CoveredEnd(at);
    if (held_to > at) {
      size_t m = static_cast<size_t>(std::min<idx_t>(n - total, held_to - at));
      tee->ReadLocal(dst + total, m, at);
      total += m;
      seq_end = at + m;
      seq_run += m;
      continue;
    }
    size_t want = static_cast<size_t>(
        std::min<idx_t>(n - total, tee->NextCoveredStart(at) - at));
    bool bounded = false;
    if (PrefetchWanted(at)) {
      idx_t fetch_end = 0;
      try {
        if (prefetcher->Acquire(at, fetch_end) == SFTPPrefetcher::Need::Covered) {
          continue;
        }
      } catch (const std::runtime_error &e) {
        throw IOException("%s: %s", path, e.what());
      }
      want = static_cast<size_t>(std::min<idx_t>(want, fetch_end - at));
      bounded = true;
    } else if (!prefetcher && PrefetchEligible()) {
      // A direct read of many chunks (DuckDB asks for 32 MB at a time) is fetched up to the point that starts the
      // helpers, not all at once.
      want = std::min<size_t>(want, connection_params.prefetch_chunk_size - seq_run);
    }
    size_t got = FetchRemote(dst + total, want, at, bounded);
    if (got == 0) {
      throw IOException("%s is shorter than the %llu bytes it had when its copy "
                        "began",
                        path, static_cast<unsigned long long>(tee->size));
    }
    tee->Record(dst + total, got, at);
    total += got;
    seq_end = at + got;
    seq_run += got;
  }
  return total;
}

// A file read once, with no tee: the same helpers fetch the chunks ahead of the reader, into a window of 2 x sessions
// chunks in memory instead of a copy. The reader takes what the window holds, in order, and drops what it has passed; it
// waits for a chunk a helper has and fetches a chunk itself when none does, so a refused login or a seek costs only the
// helper, never the read.
size_t SSHFSFileHandle::FetchWindowed(char *dst, size_t n, idx_t offset) {
  const idx_t size = PrefetchFileSize();
  if (size == 0 || !PrefetchEligible()) {
    return FetchRemote(dst, n, offset);
  }
  const idx_t chunk = connection_params.prefetch_chunk_size;
  size_t total = 0;
  while (total < n && offset + total < size) {
    idx_t at = offset + total;
    if (at != seq_end) {
      seq_run = 0;
      if (prefetcher) {
        prefetcher->Pause();
      }
    }
    size_t want = static_cast<size_t>(std::min<idx_t>(n - total, size - at));
    bool bounded = false;
    if (PrefetchWanted(at)) {
      window->Retain(at / chunk, at / chunk + 2 * connection_params.prefetch_sessions);
      idx_t held_to = window->CoveredEnd(at);
      if (held_to > at) {
        size_t m = static_cast<size_t>(std::min<idx_t>(want, held_to - at));
        window->ReadLocal(dst + total, m, at);
        total += m;
        seq_end = at + m;
        seq_run += m;
        continue;
      }
      idx_t fetch_end = 0;
      try {
        if (prefetcher->Acquire(at, fetch_end) == SFTPPrefetcher::Need::Covered) {
          continue;
        }
      } catch (const std::runtime_error &e) {
        throw IOException("%s: %s", path, e.what());
      }
      want = static_cast<size_t>(std::min<idx_t>(want, fetch_end - at));
      bounded = true;
    } else if (!prefetcher) {
      // Fetched up to the point that starts the helpers, not all at once.
      want = std::min<size_t>(want, chunk - seq_run);
    }
    size_t got = FetchRemote(dst + total, want, at, bounded);
    if (got == 0) {
      break; // the end of the file
    }
    total += got;
    seq_end = at + got;
    seq_run += got;
  }
  return total;
}

idx_t SSHFSFileHandle::PrefetchFileSize() const {
  if (tee) {
    return tee->size;
  }
  return ra_stats_taken && (ra_stats.flags & LIBSSH2_SFTP_ATTR_SIZE) ? static_cast<idx_t>(ra_stats.filesize) : 0;
}

// A big file read in order is prefetched. The run of reads that decides it is a chunk long, so a sniffing read that
// stops, or a seeking reader (a footer, a zip's directory), starts no connections.
bool SSHFSFileHandle::PrefetchEligible() const {
  return connection_params.prefetch_sessions > 0 && !prefetch_closed &&
         PrefetchFileSize() >= connection_params.prefetch_min_size;
}

bool SSHFSFileHandle::PrefetchWanted(idx_t at) {
  if (!PrefetchEligible() || seq_run < connection_params.prefetch_chunk_size) {
    return false;
  }
  if (!prefetcher) {
    StartPrefetch();
  }
  return true;
}

void SSHFSFileHandle::StartPrefetch() {
  // Extra logins fail fast: a server that refuses them leaves the reader with fewer connections, not a long wait.
  auto params = connection_params;
  params.max_retries = 1;
  params.initial_retry_delay_ms = 200;
  params.timeout_seconds = std::min(params.timeout_seconds, 60);

  PrefetchConfig config;
  config.sessions = params.prefetch_sessions;
  config.chunk_size = params.prefetch_chunk_size;
  config.max_attempts = params.prefetch_max_attempts;
  config.log = [](const std::string &message) { SSHFS_LOG("  [PREFETCH] " << message); };
  if (!tee) {
    // memory: sessions x chunk x 2, the window the helpers may fill ahead of the reader
    config.initial_ahead = config.max_ahead = 2 * config.sessions;
  }

  const bool check_mtime = ra_stats_taken && (ra_stats.flags & LIBSSH2_SFTP_ATTR_ACMODTIME);
  const uint64_t mtime = ra_stats.mtime;
  const idx_t size = PrefetchFileSize();
  auto remote_path = path;
  if (tee) {
    prefetch_sink = make_uniq<TeePrefetchSink>(*tee);
  } else {
    auto sink = make_uniq<WindowPrefetchSink>(size, config.chunk_size);
    window = sink.get();
    prefetch_sink = std::move(sink);
  }
  prefetcher = make_uniq<SFTPPrefetcher>(
      config, *prefetch_sink, [params, remote_path, size, check_mtime, mtime]() {
        return std::unique_ptr<PrefetchSource>(
            new SFTPPrefetchSource(params, remote_path, size, check_mtime, mtime));
      });
  prefetcher->Pause(); // the first Acquire puts the window at the reader
  prefetcher->Start();
  SSHFS_LOG("  [PREFETCH] " << path << ": " << config.sessions << " sessions, "
                            << config.chunk_size / 1024 << " KiB chunks");
}

// Stops the helpers and closes their connections: a read that ends early does not download the rest.
void SSHFSFileHandle::StopPrefetch(idx_t reader_position) {
  if (!prefetcher) {
    return;
  }
  auto stats = prefetcher->Stop(reader_position);
  std::ostringstream per_session;
  for (auto bytes : stats.bytes_per_session) {
    per_session << ' ' << bytes;
  }
  SSHFS_LOG("  [PREFETCH] " << path << " closed: " << stats.sessions_connected << "/" << stats.sessions_started
                            << " sessions connected, bytes per session:" << per_session.str()
                            << ", reader stalls " << stats.reader_stalls << ", retries " << stats.retries
                            << ", held past the reader " << stats.overshoot << " bytes");
  prefetcher.reset();
  window = nullptr;
  prefetch_sink.reset();
  prefetch_closed = true; // not started again by a late read of a closed handle
}

int64_t SSHFSFileHandle::ReadAt(void *buffer, int64_t nr_bytes, idx_t location) {
  if (readahead > 0 && nr_bytes > 0 && buffer && ssh_client) {
    std::lock_guard<std::mutex> guard(ra_mutex);
    file_position = location;
    return ReadBufferedLocked(buffer, nr_bytes);
  }
  Seek(location);
  return Read(buffer, nr_bytes);
}

int64_t SSHFSFileHandle::ReadBuffered(void *buffer, int64_t nr_bytes) {
  std::lock_guard<std::mutex> guard(ra_mutex);
  return ReadBufferedLocked(buffer, nr_bytes);
}

int64_t SSHFSFileHandle::ReadBufferedLocked(void *buffer, int64_t nr_bytes) {
  char *out = static_cast<char *>(buffer);
  size_t total = 0;
  const size_t want_total = static_cast<size_t>(nr_bytes);
  // Bytes this handle already served are read again from the buffer: check
  // that the file is still the one it holds, at most once a second.
  static constexpr auto RECHECK_INTERVAL = std::chrono::seconds(1);
  if (file_position < ra_served_end && ra_len > 0 &&
      std::chrono::steady_clock::now() - ra_checked_at >= RECHECK_INTERVAL) {
    DropReadAheadIfChanged();
  }
  while (total < want_total) {
    if (file_position >= ra_start && file_position < ra_start + ra_len) {
      size_t n = std::min<size_t>(want_total - total, ra_start + ra_len - file_position);
      memcpy(out + total, ra_buf.data() + (file_position - ra_start), n);
      file_position += n;
      total += n;
      continue;
    }
    // Every fetch is of the file as it is now: the first one takes the
    // baseline, a later one drops what a changed file left behind.
    DropReadAheadIfChanged();
    size_t remaining = want_total - total;
    if (remaining >= readahead) {
      size_t got = FetchInto(out + total, remaining, file_position);
      file_position += got;
      total += got;
      break;
    }
    ra_buf.resize(readahead);
    ra_start = file_position;
    ra_len = FetchInto(ra_buf.data(), readahead, file_position);
    if (ra_len == 0) {
      break;
    }
  }
  ra_served_end = std::max<idx_t>(ra_served_end, file_position);
  return static_cast<int64_t>(total);
}

SSHFSFileHandle::~SSHFSFileHandle() {
  try {
    Close();
  } catch (...) {
    // Destructor should not throw
  }
}

void SSHFSFileHandle::Close() {
  auto close_start = std::chrono::steady_clock::now();

  StopPrefetch(seq_end);

  // Only the read-ahead path keeps a read handle open
  CloseReadHandle();

  if (!write_buffer.empty() || buffer_dirty) {
    try {
      auto flush_start = std::chrono::steady_clock::now();
      Flush();
      auto flush_end = std::chrono::steady_clock::now();
      auto flush_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          flush_end - flush_start)
                          .count();
      if (IsDebugLoggingEnabled()) {
        std::cerr << "[TIMING] Final Flush: " << flush_ms << "ms" << std::endl;
      }
    } catch (std::exception &e) {
      // Rethrow - no cleanup needed with direct append
      throw;
    }
  }

  // Wait for all async uploads to complete
  if (chunk_count > 0) {
    auto wait_start = std::chrono::steady_clock::now();
    size_t initial_uploads = uploads_in_progress.load();
    if (IsDebugLoggingEnabled()) {
      std::cerr << "[TIMING] Waiting for " << initial_uploads
                << " async uploads to complete..." << std::endl;
    }

    std::unique_lock<std::mutex> lock(buffers_lock);
    upload_complete_cv.wait(
        lock, [this]() { return uploads_in_progress.load() == 0; });

    auto wait_end = std::chrono::steady_clock::now();
    auto wait_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                       wait_end - wait_start)
                       .count();
    if (IsDebugLoggingEnabled()) {
      std::cerr << "[TIMING] All uploads completed in " << wait_ms << "ms"
                << std::endl;
    }

    // Check for errors after all uploads complete
    CheckUploadErrors();
  }

  // No assembly or cleanup needed - chunks appended directly to final file

  auto close_end = std::chrono::steady_clock::now();
  auto close_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                      close_end - close_start)
                      .count();
  if (IsDebugLoggingEnabled()) {
    std::cerr << "[TIMING] Total Close: " << close_ms << "ms" << std::endl;
  }
}

int64_t SSHFSFileHandle::Write(void *buffer, int64_t nr_bytes) {
  if (nr_bytes <= 0) {
    return 0;
  }

  const char *data = static_cast<const char *>(buffer);
  size_t bytes_written = 0;

  while (bytes_written < static_cast<size_t>(nr_bytes)) {
    // Calculate how much we can write to current buffer
    size_t space_left = chunk_size - write_buffer.size();
    size_t to_write =
        std::min(space_left, static_cast<size_t>(nr_bytes) - bytes_written);

    // Append to buffer
    write_buffer.insert(write_buffer.end(), data + bytes_written,
                        data + bytes_written + to_write);
    buffer_dirty = true;
    bytes_written += to_write;

    // If buffer is full, flush it
    if (write_buffer.size() >= chunk_size) {
      FlushChunk();
    }
  }

  // Track total bytes written for progress reporting
  total_bytes_written += nr_bytes;

  return nr_bytes;
}

void SSHFSFileHandle::Flush() {
  if (!write_buffer.empty() && buffer_dirty) {
    FlushChunk();
  }
}

int64_t SSHFSFileHandle::Read(void *buffer, int64_t nr_bytes) {
  if (nr_bytes <= 0) {
    return 0;
  }

  if (!buffer) {
    throw IOException("SSHFSFileHandle::Read: buffer is null");
  }

  if (!ssh_client) {
    throw IOException("SSHFSFileHandle::Read: ssh_client is null");
  }

  if (readahead > 0) {
    return ReadBuffered(buffer, nr_bytes);
  }

  auto read_start = std::chrono::steady_clock::now();

  if (IsDebugLoggingEnabled()) {
    std::cerr << "  [READ-REQUEST] DuckDB requesting " << nr_bytes
              << " bytes at position " << file_position << std::endl;
  }

  // Retry logic for transient errors (timeout, socket disconnect)
  const int MAX_RETRIES = 5;
  int retry_count = 0;
  int64_t result = 0;

  while (retry_count <= MAX_RETRIES) {
    try {
      // Serialize ALL libssh2 use on this client's session (libssh2 sessions
      // are NOT thread-safe). The lease holds the client's session lock,
      // connecting first if needed, and the pooled SFTP channel until the end
      // of this scope: open file, read, close file, release.
      auto sftp_borrow_start = std::chrono::steady_clock::now();
      SSHClient::SFTPLease lease(*ssh_client);
      LIBSSH2_SFTP *sftp = lease.Get();
      auto sftp_borrow_ms =
          std::chrono::duration_cast<std::chrono::milliseconds>(
              std::chrono::steady_clock::now() - sftp_borrow_start)
              .count();

      // Open file for this read
      auto file_open_start = std::chrono::steady_clock::now();
      LIBSSH2_SFTP_HANDLE *handle =
          libssh2_sftp_open(sftp, path.c_str(), LIBSSH2_FXF_READ, 0);
      if (!handle) {
        int sftp_error = libssh2_sftp_last_error(sftp);
        throw IOException("Failed to open remote file for reading: %s\n"
                          "  → SFTP error code: %d\n"
                          "  → File may not exist, check path and permissions\n"
                          "  → Verify file exists on server before reading",
                          path.c_str(), sftp_error);
      }
      auto file_open_ms =
          std::chrono::duration_cast<std::chrono::milliseconds>(
              std::chrono::steady_clock::now() - file_open_start)
              .count();

      if (IsDebugLoggingEnabled()) {
        std::cerr << "  [READ-OPERATION] Opened file (borrow: "
                  << sftp_borrow_ms << "ms, open: " << file_open_ms << "ms)"
                  << std::endl;
      }

      // Seek to position
      libssh2_sftp_seek64(handle, file_position);

      // Read in calls of read_call_size (sshfs_read_call_kb)
      const size_t CHUNK_SIZE = std::max<size_t>(connection_params.read_call_size, 4096);
      size_t total_read = 0;
      char *buf = static_cast<char *>(buffer);

      while (total_read < static_cast<size_t>(nr_bytes)) {
        size_t bytes_remaining = static_cast<size_t>(nr_bytes) - total_read;
        size_t bytes_to_read = std::min(bytes_remaining, CHUNK_SIZE);

        ssize_t nread =
            libssh2_sftp_read(handle, buf + total_read, bytes_to_read);

        if (nread < 0) {
          int sftp_error = libssh2_sftp_last_error(sftp);
          if (IsDebugLoggingEnabled()) {
            std::cerr << "  [READ-ERROR] libssh2_sftp_read failed: " << nread
                      << ", SFTP error: " << sftp_error
                      << ", total_read so far: " << total_read << std::endl;
          }
          libssh2_sftp_close(handle);

          // Check if this is a transient error worth retrying
          if (nread == LIBSSH2_ERROR_TIMEOUT ||
              nread == LIBSSH2_ERROR_SOCKET_DISCONNECT ||
              nread == LIBSSH2_ERROR_SOCKET_SEND ||
              nread == LIBSSH2_ERROR_SOCKET_RECV) {
            // Throw to trigger retry logic below
            throw IOException("Transient SFTP error: %zd", nread);
          }

          // Permanent error - don't retry
          throw IOException("Failed to read from SFTP file: %s (libssh2 error: "
                            "%zd, SFTP error: %d, read %zu/%lld bytes)",
                            path, nread, sftp_error, total_read, nr_bytes);
        } else if (nread == 0) {
          break; // EOF
        }

        total_read += nread;
      }

      // Close file; the lease returns the SFTP channel to the pool
      libssh2_sftp_close(handle);

      // Update file position
      file_position += total_read;

      auto read_end = std::chrono::steady_clock::now();
      auto read_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                         read_end - read_start)
                         .count();
      if (IsDebugLoggingEnabled()) {
        std::cerr << "  [READ-COMPLETE] Read " << total_read << " bytes in "
                  << read_ms << "ms (pooled session, closed file handle)"
                  << std::endl;
      }

      return static_cast<int64_t>(total_read);

    } catch (const IOException &e) {
      // Check if error message contains "Transient"
      std::string error_msg = e.what();
      bool is_transient = error_msg.find("Transient") != std::string::npos;

      if (!is_transient || retry_count >= MAX_RETRIES) {
        // Not transient or out of retries - rethrow
        throw;
      }

      // Transient error - retry with reconnection
      retry_count++;
      if (IsDebugLoggingEnabled()) {
        std::cerr
            << "  [RETRY] Transient error detected, reconnecting... (attempt "
            << retry_count << "/" << MAX_RETRIES << ")" << std::endl;
      }

      // Disconnect and reconnect
      ssh_client->Disconnect();
      std::this_thread::sleep_for(
          std::chrono::milliseconds(100 * retry_count)); // Exponential backoff
      ssh_client->Connect();
    }
  }

  // Should never reach here
  throw IOException("Failed to read after %d retries", MAX_RETRIES);
}

void SSHFSFileHandle::Seek(idx_t location) { file_position = location; }

void SSHFSFileHandle::FlushChunk() {
  if (write_buffer.empty()) {
    return;
  }

  auto chunk_start = std::chrono::steady_clock::now();

  // Check for previous upload errors
  CheckUploadErrors();

  // Create buffer object for async upload
  auto buffer = std::make_shared<SSHFSWriteBuffer>();
  buffer->part_no = chunk_count;
  buffer->data = std::move(write_buffer); // Move to avoid copy

  if (IsDebugLoggingEnabled()) {
    double mb_size = buffer->data.size() / (1024.0 * 1024.0);
    std::cerr << "[TIMING] FlushChunk #" << chunk_count << " (" << mb_size
              << " MB) - queueing for async "
              << (chunk_count == 0 ? "upload" : "append") << std::endl;
  }

  // Wait if too many uploads in progress
  {
    std::unique_lock<std::mutex> lock(buffers_lock);
    upload_complete_cv.wait(lock, [this]() {
      return uploads_in_progress < max_concurrent_uploads ||
             has_upload_error.load();
    });

    // Check for errors again after wait
    CheckUploadErrors();

    // Add buffer to active list
    write_buffers.push_back(buffer);
  }

  // Start async upload
  uploads_in_progress.fetch_add(1);
  UploadChunkAsync(buffer);

  // Reset for next chunk
  write_buffer.clear();
  buffer_dirty = false;
  chunk_count++;

  auto chunk_end = std::chrono::steady_clock::now();
  auto chunk_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                      chunk_end - chunk_start)
                      .count();
  if (IsDebugLoggingEnabled()) {
    std::cerr << "[TIMING] FlushChunk #" << (chunk_count - 1) << " queued in "
              << chunk_ms << "ms (upload continues in background)" << std::endl;
  }
}

void SSHFSFileHandle::CheckUploadErrors() {
  if (has_upload_error.load()) {
    if (first_upload_error) {
      std::rethrow_exception(first_upload_error);
    }
    throw IOException("Upload error occurred but no exception was captured");
  }
}

void SSHFSFileHandle::UploadChunkAsync(
    std::shared_ptr<SSHFSWriteBuffer> buffer) {
  // Mark as uploading
  bool expected = false;
  if (!buffer->uploading.compare_exchange_strong(expected, true)) {
    return; // Already uploading
  }

  // Launch detached thread for upload
  std::thread upload_thread([this, buffer]() {
    auto upload_start = std::chrono::steady_clock::now();
    const size_t chunk_bytes = buffer->data.size();

    try {
      bool is_first_chunk = (buffer->part_no == 0);
      if (IsDebugLoggingEnabled()) {
        std::cerr << "  [ASYNC] Starting background "
                  << (is_first_chunk ? "upload" : "append") << " of chunk #"
                  << buffer->part_no << " ("
                  << buffer->data.size() / (1024.0 * 1024.0) << " MB)"
                  << std::endl;
      }

      // Chunks append to the file, so they must reach the server in order:
      // with several uploads in flight, a later chunk's thread could take the
      // session lock first and append ahead of (or, for chunk 1, before the
      // creation by) the chunk before it. Wait for this chunk's turn, and do
      // not append past a chunk that failed.
      {
        std::unique_lock<std::mutex> lock(buffers_lock);
        upload_complete_cv.wait(lock, [this, &buffer]() {
          return next_upload_part == buffer->part_no || has_upload_error.load();
        });
      }
      CheckUploadErrors();

      // Upload directly to final file (append for chunks after first)
      ssh_client->UploadChunk(path, buffer->data.data(), buffer->data.size(),
                              !is_first_chunk);

      // Mark as successfully uploaded
      buffer->uploaded.store(true);
      chunks_uploaded.fetch_add(1);
      bytes_uploaded.fetch_add(chunk_bytes);

      auto upload_end = std::chrono::steady_clock::now();
      auto upload_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                           upload_end - upload_start)
                           .count();
      if (IsDebugLoggingEnabled()) {
        double mb_per_sec =
            chunk_bytes / (1024.0 * 1024.0) / (upload_ms / 1000.0);
        std::cerr << "  [ASYNC] Completed chunk #" << buffer->part_no << " in "
                  << upload_ms << "ms (" << mb_per_sec << " MB/s)" << std::endl;
      }

    } catch (...) {
      if (IsDebugLoggingEnabled()) {
        std::cerr << "  [ASYNC] ERROR uploading chunk #" << buffer->part_no
                  << std::endl;
      }

      // Capture first error
      bool expected_error = false;
      if (has_upload_error.compare_exchange_strong(expected_error, true)) {
        first_upload_error = std::current_exception();
      }
      buffer->upload_error = std::current_exception();
    }

    // The chunk's data is not needed once its upload has ended, whether it
    // succeeded or failed (a failure is kept in first_upload_error and thrown
    // by the next write or the close). Free it now: keeping every chunk until
    // the close held the whole file in memory when the writer outran the upload.
    ReleaseBuffer(buffer);

    // Let the next chunk go (a failed one has set has_upload_error, which
    // releases every waiter)
    {
      std::lock_guard<std::mutex> lock(buffers_lock);
      next_upload_part = buffer->part_no + 1;
    }

    // Decrement in-progress counter and notify
    uploads_in_progress.fetch_sub(1);
    upload_complete_cv.notify_all();
  });

  upload_thread.detach();
}

void SSHFSFileHandle::ReleaseBuffer(
    const std::shared_ptr<SSHFSWriteBuffer> &buffer) {
  std::lock_guard<std::mutex> lock(buffers_lock);
  // swap with an empty vector: clear() alone keeps the capacity allocated
  std::vector<char>().swap(buffer->data);
  write_buffers.erase(
      std::remove(write_buffers.begin(), write_buffers.end(), buffer),
      write_buffers.end());
}

LIBSSH2_SFTP_ATTRIBUTES SSHFSFileHandle::GetCachedFileStats() {
  // Cache file stats to avoid repeated SFTP sessions
  // Stats are cached for the lifetime of this file handle
  if (!stats_cached) {
    cached_file_stats = ssh_client->GetFileStats(path);
    stats_cached = true;

    if (IsDebugLoggingEnabled()) {
      std::cerr << "  [CACHE] First GetFileStats - caching for file lifetime"
                << std::endl;
    }
  }
  return cached_file_stats;
}

idx_t SSHFSFileHandle::GetProgress() {
  // Return bytes uploaded + bytes in current write buffer
  // This provides accurate progress during both writing and uploading phases
  return bytes_uploaded.load() + write_buffer.size();
}

} // namespace duckdb
