#pragma once

#include "duckdb.hpp"
#include "duckdb/common/file_system.hpp"
#include "ssh_client.hpp"
#include "sshfs_prefetch.hpp"
#include "sshfs_tee.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <libssh2.h>
#include <libssh2_sftp.h>
#include <memory>
#include <mutex>
#include <vector>

namespace duckdb {

class SSHFSFileSystem;

// Buffer for async chunk uploads (similar to S3WriteBuffer)
struct SSHFSWriteBuffer {
  size_t part_no;
  std::vector<char> data;
  std::atomic<bool> uploading{false};
  std::atomic<bool> uploaded{false};
  std::exception_ptr upload_error;
};

class SSHFSFileHandle : public FileHandle {
public:
  SSHFSFileHandle(FileSystem &file_system, std::string path,
                  FileOpenFlags flags, std::shared_ptr<SSHClient> client,
                  const SSHConnectionParams &params);
  ~SSHFSFileHandle() override;

  void Close() override;

  // Write operations
  int64_t Write(void *buffer, int64_t nr_bytes);
  void Flush();

  // Read operations
  int64_t Read(void *buffer, int64_t nr_bytes);
  // Reads at `location`, the seek and the read as one step: threads share a handle.
  int64_t ReadAt(void *buffer, int64_t nr_bytes, idx_t location);

  // A handle that reads a registered copy (see sshfs_tee.hpp): what it fetches
  // from the remote it also writes into the copy, and what the copy holds it
  // reads from the copy.
  void SetTee(std::shared_ptr<TeeCopy> copy) { tee = std::move(copy); }
  const std::shared_ptr<TeeCopy> &GetTee() const { return tee; }

  // Seek operations
  void Seek(idx_t location);
  idx_t GetPosition() const { return file_position; }

  // Getters for stats
  std::shared_ptr<SSHClient> GetClient() const { return ssh_client; }
  const std::string &GetRemotePath() const { return path; }

  // Get cached file stats (initializes cache on first call)
  LIBSSH2_SFTP_ATTRIBUTES GetCachedFileStats();

  // Override GetProgress for better progress indication during uploads
  idx_t GetProgress() override;

private:
  std::string path;
  std::shared_ptr<SSHClient> ssh_client;
  SSHConnectionParams connection_params;

  // File position tracking
  idx_t file_position = 0;

  // Buffering for chunked writes
  std::vector<char> write_buffer;
  bool buffer_dirty = false;
  size_t chunk_size = 50 * 1024 * 1024; // 50MB default
  size_t chunk_count = 0;

  // File stats caching - avoid repeated SFTP stat calls
  LIBSSH2_SFTP_ATTRIBUTES cached_file_stats;
  bool stats_cached = false;

  // Streaming upload members (async chunk uploads like S3). Holds only the
  // chunks whose upload has not ended: at most max_concurrent_uploads of them.
  std::vector<std::shared_ptr<SSHFSWriteBuffer>> write_buffers;
  std::mutex buffers_lock;
  std::condition_variable upload_complete_cv;
  std::atomic<size_t> uploads_in_progress{0};
  std::atomic<size_t> chunks_uploaded{0};
  std::atomic<size_t> bytes_uploaded{
      0}; // Track bytes actually uploaded for progress
  std::atomic<bool> has_upload_error{false};
  std::exception_ptr first_upload_error;
  size_t max_concurrent_uploads = 2; // Conservative for SFTP
  // The part number whose upload may start next: chunks append in order.
  // Guarded by buffers_lock.
  size_t next_upload_part = 0;
  size_t total_bytes_written =
      0; // Total bytes written by DuckDB (for progress)

  // Read-ahead: a read-only handle keeps one SFTP read handle open for its
  // lifetime and serves reads from a buffer of DEFAULT_READAHEAD bytes
  // (SSHFS_READAHEAD=<bytes> overrides it; 0 restores open/read/close per
  // request). The session lease is taken per fetch, not held across requests.
  static constexpr size_t DEFAULT_READAHEAD = 4 * 1024 * 1024;
  size_t readahead = 0;
  std::mutex ra_mutex; // guards the read-ahead state below

  LIBSSH2_SFTP_HANDLE *read_handle = nullptr;
  uint64_t read_handle_generation = 0;
  idx_t read_handle_pos = 0;
  std::vector<char> ra_buf;
  idx_t ra_start = 0;
  idx_t ra_len = 0;
  // What the buffer and the read handle were taken from: the file's size and
  // modification time when they were first read. A change drops both
  // (DropReadAheadIfChanged), so a file replaced while this handle is open is
  // read as it is now, never from the buffer of the file it was.
  LIBSSH2_SFTP_ATTRIBUTES ra_stats;
  bool ra_stats_taken = false;
  idx_t ra_served_end = 0; // the end of the furthest read served so far
  std::chrono::steady_clock::time_point ra_checked_at;
  void DropReadAheadIfChanged();
  std::shared_ptr<TeeCopy> tee;
  // Parallel prefetch into the tee's copy (sshfs_prefetch.hpp): started once the reads of a big file are sequential,
  // stopped when the handle closes. The sink is declared first so it outlives the prefetcher.
  std::unique_ptr<PrefetchSink> prefetch_sink;
  std::unique_ptr<SFTPPrefetcher> prefetcher;
  bool prefetch_closed = false;
  idx_t seq_end = 0; // where the last range served ended
  idx_t seq_run = 0; // bytes served in a row up to seq_end
  // A file with no tee is prefetched into a bounded window in memory (WindowPrefetchSink); `window` is that sink while
  // the prefetcher runs.
  WindowPrefetchSink *window = nullptr;
  size_t FetchWindowed(char *dst, size_t n, idx_t offset);
  // The size the prefetch works on: the tee's, or the file's as the first fetch saw it (0 when unknown).
  idx_t PrefetchFileSize() const;
  bool PrefetchEligible() const;
  bool PrefetchWanted(idx_t at);
  void StartPrefetch();
  void StopPrefetch(idx_t reader_position);
  int64_t ReadBuffered(void *buffer, int64_t nr_bytes);
  int64_t ReadBufferedLocked(void *buffer, int64_t nr_bytes);
  // `n` bytes at `offset` as a read gets them: from the tee's copy where it
  // holds them, else from the remote (written into the copy).
  size_t FetchInto(char *dst, size_t n, idx_t offset);
  // `bounded`: the caller wants [offset, offset + n) and nothing past it, so the libssh2 read-ahead is kept inside it.
  size_t FetchRemote(char *dst, size_t n, idx_t offset, bool bounded = false);
  void CloseReadHandle();

  void FlushChunk();

  // Streaming upload methods
  void UploadChunkAsync(std::shared_ptr<SSHFSWriteBuffer> buffer);
  // Frees a chunk's data and drops it from write_buffers once its upload ended
  void ReleaseBuffer(const std::shared_ptr<SSHFSWriteBuffer> &buffer);
  void CheckUploadErrors();
};

} // namespace duckdb
