#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

// Parallel prefetch of one remote file into a tee's copy (sshfs_tee.hpp).
//
// The copy is split into chunks. Helper sessions (one thread and one SFTP connection each) fetch the chunks just ahead
// of the reader's position and write them into the copy at their own offsets; the copy's map of fetched ranges is the
// high-water mark the reader waits on. Memory holds only the pieces in flight (one per helper); the bytes wait on disk.
//
// This file depends on the standard library only, so the scheduling can be tested with fake sources (see
// test/cpp/prefetch_test.cpp).

namespace duckdb {

// The copy the prefetcher fills; the tee's own map of ranges answers these (TeeSink in sshfs_file_handle.cpp).
class PrefetchSink {
public:
  virtual ~PrefetchSink() = default;
  virtual uint64_t Size() = 0;
  // The end of the held range containing `offset`, or `offset` when none does.
  virtual uint64_t CoveredEnd(uint64_t offset) = 0;
  // The start of the first held range after `offset`, or Size() when none follows.
  virtual uint64_t NextCoveredStart(uint64_t offset) = 0;
  // Writes `n` bytes at `offset` and marks them held. Throws when the copy cannot be written.
  virtual void Record(const char *src, size_t n, uint64_t offset) = 0;
  // True once the copy holds the whole file.
  virtual bool IsComplete() = 0;
};

// A bounded window of chunks in memory, for a file read once (no tee, so no copy to fill). Helpers record whole chunks into
// it in order; the reader copies out of it and drops what it has passed. Only the chunks from the reader's chunk to the
// end of the prefetcher's window are held, so memory is that many chunks.
class WindowPrefetchSink final : public PrefetchSink {
public:
  WindowPrefetchSink(uint64_t size, uint64_t chunk_size);
  uint64_t Size() override { return size; }
  uint64_t CoveredEnd(uint64_t offset) override;
  uint64_t NextCoveredStart(uint64_t) override { return size; }
  // Appends to the chunk's filled prefix. A range before what is held is ignored, a range after it is an error. Bytes of
  // a chunk the reader has dropped are discarded.
  void Record(const char *src, size_t n, uint64_t offset) override;
  bool IsComplete() override { return false; }
  // Copies `n` bytes at `offset` out of the window; the range must be covered.
  void ReadLocal(char *dst, size_t n, uint64_t offset);
  // Frees every chunk outside [first_chunk, end_chunk): what the reader has passed, and what a seek left beyond.
  void Retain(uint64_t first_chunk, uint64_t end_chunk);
  // The most chunks held at once.
  size_t PeakChunks();

private:
  struct Chunk {
    std::unique_ptr<char[]> bytes;
    uint64_t length = 0; // the chunk's size (the last one may be short)
    uint64_t filled = 0;
  };
  const uint64_t size;
  const uint64_t chunk_size;
  std::mutex lock;
  std::map<uint64_t, std::shared_ptr<Chunk>> chunks;
  uint64_t first_retained = 0;
  uint64_t end_retained = UINT64_MAX;
  size_t peak = 0;
};

// One helper's connection to the remote file.
class PrefetchSource {
public:
  virtual ~PrefetchSource() = default;
  // Connects and opens the file. Throws when the login is refused or the file is not the one the copy began from.
  virtual void Open() = 0;
  // Reads `n` bytes at `offset`, fewer only at the end of the file. Throws on a failed read. `range_end` is where the
  // caller's range ends (the end of the chunk): a source that reads ahead should not go past it, as those bytes are
  // fetched by someone else.
  virtual size_t Read(char *dst, size_t n, uint64_t offset, uint64_t range_end) = 0;
  // Drops the connection. Open() may be called again after it.
  virtual void Close() = 0;
};

// An error no retry can fix (the file changed, the copy cannot be written): the read fails at once.
class PrefetchFatalError : public std::runtime_error {
public:
  using std::runtime_error::runtime_error;
};

// The most helper sessions asked for. 16 sessions got past a server's MaxStartups but ran 10-16% slower than 4 to 8.
constexpr int64_t MAX_PREFETCH_SESSIONS = 8;

// The sshfs_prefetch_sessions setting as a session count: 0 (off) to MAX_PREFETCH_SESSIONS.
inline size_t ClampPrefetchSessions(int64_t requested) {
  return static_cast<size_t>(requested < 0 ? 0 : requested > MAX_PREFETCH_SESSIONS ? MAX_PREFETCH_SESSIONS : requested);
}

struct PrefetchConfig {
  size_t sessions = 4;                   // helper connections
  uint64_t chunk_size = 8u << 20;        // the unit helpers claim; the reader's own fetches stay inside one
  size_t piece_size = 1u << 20;          // bytes read and written at a time: the memory one helper holds
  int max_attempts = 3;                  // tries of one chunk before the read fails
  int retry_delay_ms = 200;              // before a retry; times the attempt number
  size_t initial_ahead = 0;              // chunks ahead of the reader at first (0: one per session)
  size_t max_ahead = 0;                  // the most chunks ahead (0: four per session)
  std::function<void(const std::string &)> log; // optional, for debug logging
};

struct PrefetchStats {
  size_t sessions_started = 0;                 // helpers asked for
  size_t sessions_connected = 0;               // helpers whose login succeeded
  std::vector<uint64_t> bytes_per_session;     // bytes each connected helper fetched
  uint64_t reader_stalls = 0;                  // times the reader waited for a helper's chunk
  uint64_t retries = 0;                        // chunk attempts that failed and were tried again
  uint64_t overshoot = 0;                      // bytes held past the reader's position when it stopped
};

class SFTPPrefetcher {
public:
  using SourceFactory = std::function<std::unique_ptr<PrefetchSource>()>;

  SFTPPrefetcher(PrefetchConfig config, PrefetchSink &sink, SourceFactory factory);
  ~SFTPPrefetcher();

  enum class Need {
    Covered, // the copy now holds the byte: read it from there
    Fetch    // the caller fetches it itself, up to `fetch_end`
  };

  // Starts the helper threads; each connects on its own, so the reader does not wait for the logins.
  void Start();
  // The reader needs the byte at `at`, which the copy does not hold. Moves the window to `at`. Waits while a helper has
  // the chunk holding it; otherwise claims the chunk for the caller, who fetches [at, fetch_end) and records it.
  // Throws std::runtime_error when a chunk could not be fetched.
  Need Acquire(uint64_t at, uint64_t &fetch_end);
  // The reader left sequential reading (a far seek): helpers claim nothing new until the next Acquire.
  void Pause();
  // Stops the helpers, closes their connections and returns what they did. Safe to call again.
  PrefetchStats Stop(uint64_t reader_position);

private:
  enum class Owner { Reader, Helper };

  void Run(size_t index);
  // Waits for a chunk to fetch; false when the prefetcher stops.
  bool Claim(std::unique_lock<std::mutex> &lock, uint64_t &chunk);
  // Fetches the part of the chunk the copy lacks. Throws on a failed read.
  void FetchChunk(PrefetchSource &source, uint64_t chunk, std::vector<char> &buffer, uint64_t &fetched);
  bool ChunkCovered(uint64_t chunk);
  void Log(const std::string &message);
  void Fail(const std::string &message);

  PrefetchConfig config;
  PrefetchSink &sink;
  SourceFactory factory;
  uint64_t chunk_count = 0;

  std::mutex mutex;
  std::condition_variable reader_cv; // a helper recorded a piece, finished a chunk or failed
  std::condition_variable work_cv;   // the window moved, a chunk was freed, or the prefetcher stops
  std::vector<std::thread> threads;
  std::map<uint64_t, Owner> claims;
  std::map<uint64_t, int> failures;
  uint64_t reader_chunk = 0;
  uint64_t furthest = 0; // the end of the furthest range a helper recorded
  size_t ahead = 0;
  bool paused = false;
  std::atomic<bool> stopping{false};
  bool started = false;
  std::string error;
  PrefetchStats stats;
};

} // namespace duckdb
