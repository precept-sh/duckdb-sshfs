#include "sshfs_prefetch.hpp"
#include <algorithm>
#include <chrono>
#include <cstring>
#include <exception>

namespace duckdb {

WindowPrefetchSink::WindowPrefetchSink(uint64_t size_p, uint64_t chunk_size_p)
    : size(size_p), chunk_size(std::max<uint64_t>(chunk_size_p, 1)) {}

uint64_t WindowPrefetchSink::CoveredEnd(uint64_t offset) {
  std::lock_guard<std::mutex> guard(lock);
  auto held = chunks.find(offset / chunk_size);
  if (held == chunks.end()) {
    return offset;
  }
  const uint64_t end = (offset / chunk_size) * chunk_size + held->second->filled;
  return end > offset ? end : offset;
}

void WindowPrefetchSink::Record(const char *src, size_t n, uint64_t offset) {
  if (n == 0) {
    return;
  }
  const uint64_t index = offset / chunk_size;
  const uint64_t chunk_start = index * chunk_size;
  if (offset + n > chunk_start + chunk_size) {
    throw std::runtime_error("a range recorded across a chunk boundary");
  }
  std::shared_ptr<Chunk> chunk;
  {
    std::lock_guard<std::mutex> guard(lock);
    if (index < first_retained || index >= end_retained) {
      return; // the reader has passed this chunk, or moved away from it
    }
    auto &slot = chunks[index];
    if (!slot) {
      slot = std::make_shared<Chunk>();
      slot->length = std::min<uint64_t>(chunk_size, size - chunk_start);
      slot->bytes.reset(new char[slot->length]);
      peak = std::max(peak, chunks.size());
    }
    chunk = slot;
    if (offset > chunk_start + chunk->filled) {
      throw std::runtime_error("a range recorded past the end of what the window holds of its chunk");
    }
  }
  // Only the helper that has the chunk writes it, and the reader reads below `filled`, which moves after the write.
  const uint64_t have = chunk->filled; // written under the lock below, by this chunk's only writer
  const uint64_t end = offset + n - chunk_start;
  if (end <= have) {
    return;
  }
  std::memcpy(chunk->bytes.get() + have, src + (chunk_start + have - offset), end - have);
  std::lock_guard<std::mutex> guard(lock);
  chunk->filled = std::max(chunk->filled, end);
}

void WindowPrefetchSink::ReadLocal(char *dst, size_t n, uint64_t offset) {
  size_t done = 0;
  while (done < n) {
    const uint64_t at = offset + done;
    const uint64_t index = at / chunk_size;
    std::shared_ptr<Chunk> chunk;
    uint64_t filled = 0;
    {
      std::lock_guard<std::mutex> guard(lock);
      auto held = chunks.find(index);
      if (held != chunks.end()) {
        chunk = held->second;
        filled = chunk->filled;
      }
    }
    const uint64_t within = at - index * chunk_size;
    if (!chunk || within >= filled) {
      throw std::runtime_error("a read of a range the window does not hold");
    }
    const size_t m = static_cast<size_t>(std::min<uint64_t>(n - done, filled - within));
    std::memcpy(dst + done, chunk->bytes.get() + within, m);
    done += m;
  }
}

void WindowPrefetchSink::Retain(uint64_t first_chunk, uint64_t end_chunk) {
  std::lock_guard<std::mutex> guard(lock);
  first_retained = first_chunk;
  end_retained = end_chunk;
  chunks.erase(chunks.begin(), chunks.lower_bound(first_chunk));
  chunks.erase(chunks.lower_bound(end_chunk), chunks.end());
}

size_t WindowPrefetchSink::PeakChunks() {
  std::lock_guard<std::mutex> guard(lock);
  return peak;
}

SFTPPrefetcher::SFTPPrefetcher(PrefetchConfig config_p, PrefetchSink &sink_p, SourceFactory factory_p)
    : config(std::move(config_p)), sink(sink_p), factory(std::move(factory_p)) {
  config.chunk_size = std::max<uint64_t>(config.chunk_size, 1);
  config.piece_size = std::max<size_t>(config.piece_size, 1);
  config.max_attempts = std::max(config.max_attempts, 1);
  ahead = config.initial_ahead ? config.initial_ahead : std::max<size_t>(config.sessions, 1);
  config.max_ahead = std::max(config.max_ahead ? config.max_ahead : 4 * std::max<size_t>(config.sessions, 1), ahead);
  chunk_count = (sink.Size() + config.chunk_size - 1) / config.chunk_size;
}

SFTPPrefetcher::~SFTPPrefetcher() { Stop(0); }

void SFTPPrefetcher::Log(const std::string &message) {
  if (config.log) {
    config.log(message);
  }
}

void SFTPPrefetcher::Start() {
  std::lock_guard<std::mutex> guard(mutex);
  if (started) {
    return;
  }
  started = true;
  stats.sessions_started = config.sessions;
  stats.bytes_per_session.assign(config.sessions, 0);
  for (size_t i = 0; i < config.sessions; i++) {
    threads.emplace_back([this, i] { Run(i); });
  }
}

PrefetchStats SFTPPrefetcher::Stop(uint64_t reader_position) {
  std::vector<std::thread> to_join;
  {
    std::lock_guard<std::mutex> guard(mutex);
    stopping = true;
    to_join.swap(threads);
  }
  work_cv.notify_all();
  reader_cv.notify_all();
  for (auto &thread : to_join) {
    thread.join();
  }
  std::lock_guard<std::mutex> guard(mutex);
  stats.overshoot = furthest > reader_position ? furthest - reader_position : 0;
  return stats;
}

void SFTPPrefetcher::Pause() {
  std::lock_guard<std::mutex> guard(mutex);
  paused = true;
}

bool SFTPPrefetcher::ChunkCovered(uint64_t chunk) {
  uint64_t start = chunk * config.chunk_size;
  uint64_t end = std::min<uint64_t>(sink.Size(), start + config.chunk_size);
  return sink.CoveredEnd(start) >= end;
}

// Called with the lock held.
void SFTPPrefetcher::Fail(const std::string &message) {
  if (error.empty()) {
    error = message;
  }
  reader_cv.notify_all();
  work_cv.notify_all();
}

SFTPPrefetcher::Need SFTPPrefetcher::Acquire(uint64_t at, uint64_t &fetch_end) {
  std::unique_lock<std::mutex> lock(mutex);
  const uint64_t chunk = at / config.chunk_size;
  if (chunk != reader_chunk || paused) {
    // The window follows the reader: a chunk it claimed and left is free for the helpers.
    for (auto it = claims.begin(); it != claims.end();) {
      it = (it->second == Owner::Reader && it->first != chunk) ? claims.erase(it) : std::next(it);
    }
    reader_chunk = chunk;
    paused = false;
    work_cv.notify_all();
  }
  bool stalled = false;
  while (true) {
    if (!error.empty()) {
      throw std::runtime_error(error);
    }
    if (sink.CoveredEnd(at) > at) {
      return Need::Covered;
    }
    auto held = claims.find(chunk);
    if (held == claims.end() || held->second == Owner::Reader || stopping) {
      claims[chunk] = Owner::Reader;
      fetch_end = std::min<uint64_t>(sink.Size(), (chunk + 1) * config.chunk_size);
      return Need::Fetch;
    }
    if (!stalled) {
      // The reader caught up with the helpers: let them run further ahead.
      stalled = true;
      stats.reader_stalls++;
      if (ahead < config.max_ahead) {
        ahead++;
        work_cv.notify_all();
      }
    }
    reader_cv.wait(lock);
  }
}

bool SFTPPrefetcher::Claim(std::unique_lock<std::mutex> &lock, uint64_t &chunk) {
  while (true) {
    if (stopping || !error.empty() || sink.IsComplete()) {
      return false;
    }
    if (!paused) {
      const uint64_t end = std::min<uint64_t>(chunk_count, reader_chunk + ahead);
      for (uint64_t c = reader_chunk; c < end; c++) {
        if (claims.count(c) == 0 && !ChunkCovered(c)) {
          claims[c] = Owner::Helper;
          chunk = c;
          return true;
        }
      }
    }
    work_cv.wait(lock);
  }
}

void SFTPPrefetcher::FetchChunk(PrefetchSource &source, uint64_t chunk, std::vector<char> &buffer, uint64_t &fetched) {
  uint64_t pos = chunk * config.chunk_size;
  const uint64_t end = std::min<uint64_t>(sink.Size(), pos + config.chunk_size);
  while (pos < end && !stopping) {
    // What the copy holds already (the reader's own fetches, an earlier try of this chunk) is not fetched again.
    const uint64_t held = sink.CoveredEnd(pos);
    if (held > pos) {
      pos = std::min(held, end);
      continue;
    }
    const uint64_t gap_end = std::min(end, sink.NextCoveredStart(pos));
    const size_t want = static_cast<size_t>(std::min<uint64_t>(config.piece_size, gap_end - pos));
    const size_t got = source.Read(buffer.data(), want, pos, end);
    if (got == 0) {
      throw PrefetchFatalError("the file is shorter than the " + std::to_string(sink.Size()) +
                               " bytes it had when its copy began");
    }
    try {
      sink.Record(buffer.data(), got, pos);
    } catch (const std::exception &e) {
      throw PrefetchFatalError(e.what());
    }
    pos += got;
    fetched += got;
    {
      std::lock_guard<std::mutex> guard(mutex);
      furthest = std::max(furthest, pos);
    }
    reader_cv.notify_all();
  }
}

void SFTPPrefetcher::Run(size_t index) {
  std::unique_ptr<PrefetchSource> source;
  try {
    source = factory();
    source->Open();
  } catch (const PrefetchFatalError &e) {
    std::lock_guard<std::mutex> guard(mutex);
    Fail(e.what());
    return;
  } catch (const std::exception &e) {
    // A refused login: this session does not join, the others (or the reader alone) carry on.
    Log("prefetch session " + std::to_string(index) + " not started: " + e.what());
    return;
  }
  {
    std::lock_guard<std::mutex> guard(mutex);
    stats.sessions_connected++;
  }

  std::vector<char> buffer(config.piece_size);
  uint64_t fetched = 0;
  std::unique_lock<std::mutex> lock(mutex);
  uint64_t chunk = 0;
  while (Claim(lock, chunk)) {
    lock.unlock();
    std::string failure;
    bool fatal = false;
    try {
      FetchChunk(*source, chunk, buffer, fetched);
    } catch (const PrefetchFatalError &e) {
      failure = e.what();
      fatal = true;
    } catch (const std::exception &e) {
      failure = e.what();
    }
    lock.lock();
    stats.bytes_per_session[index] = fetched;
    claims.erase(chunk);
    reader_cv.notify_all();
    if (failure.empty()) {
      work_cv.notify_all();
      continue;
    }
    if (fatal) {
      Fail(failure);
      break;
    }
    const int attempts = ++failures[chunk];
    if (attempts >= config.max_attempts) {
      Fail("prefetching bytes " + std::to_string(chunk * config.chunk_size) + "-" +
           std::to_string(std::min<uint64_t>(sink.Size(), (chunk + 1) * config.chunk_size)) + " failed after " +
           std::to_string(attempts) + " attempts: " + failure);
      break;
    }
    stats.retries++;
    Log("prefetch of chunk " + std::to_string(chunk) + " failed (attempt " + std::to_string(attempts) +
        "), retrying on a fresh session: " + failure);
    work_cv.notify_all();
    work_cv.wait_for(lock, std::chrono::milliseconds(static_cast<int64_t>(config.retry_delay_ms) * attempts),
                     [this] { return stopping.load(); });
    if (stopping) {
      break;
    }
    lock.unlock();
    bool reopened = true;
    try {
      source->Close();
      source->Open();
    } catch (const std::exception &e) {
      reopened = false;
      Log(std::string("prefetch session ") + std::to_string(index) + " could not reconnect: " + e.what());
    }
    lock.lock();
    if (!reopened) {
      break; // the chunk is free for another helper or the reader
    }
  }
  lock.unlock();
  try {
    source->Close();
  } catch (...) {
  }
}

} // namespace duckdb
