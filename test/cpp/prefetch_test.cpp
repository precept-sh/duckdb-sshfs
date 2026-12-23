// Tests of the prefetch scheduling (src/sshfs_prefetch.cpp) with fake sources and a fake copy: ordering, the window,
// retry, early stop and fallback. It needs the standard library only. Run it with scripts/run_prefetch_tests.sh.

#include "sshfs_prefetch.hpp"
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <map>
#include <mutex>
#include <random>
#include <thread>

using namespace duckdb;

static std::atomic<int> g_checks{0};
#define CHECK(cond)                                                                                                    \
  do {                                                                                                                 \
    g_checks++;                                                                                                        \
    if (!(cond)) {                                                                                                     \
      std::fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond);                                    \
      std::exit(1);                                                                                                    \
    }                                                                                                                  \
  } while (0)

static constexpr uint64_t KiB = 1024;

static char PatternByte(uint64_t offset) { return static_cast<char>((offset * 2654435761u) >> 13); }

// A copy in memory, with the same merged map of held ranges the tee keeps.
class MemorySink : public PrefetchSink {
public:
  explicit MemorySink(uint64_t size_p) : size(size_p), data(size_p, 0) {}
  uint64_t Size() override { return size; }
  uint64_t CoveredEnd(uint64_t offset) override {
    std::lock_guard<std::mutex> guard(lock);
    auto next = ranges.upper_bound(offset);
    if (next == ranges.begin()) {
      return offset;
    }
    auto held = std::prev(next);
    return held->second > offset ? held->second : offset;
  }
  uint64_t NextCoveredStart(uint64_t offset) override {
    std::lock_guard<std::mutex> guard(lock);
    auto next = ranges.upper_bound(offset);
    return next == ranges.end() ? size : std::min<uint64_t>(next->first, size);
  }
  void Record(const char *src, size_t n, uint64_t offset) override {
    if (fail_record) {
      throw std::runtime_error("disk full");
    }
    std::memcpy(data.data() + offset, src, n);
    std::lock_guard<std::mutex> guard(lock);
    uint64_t start = offset, end = offset + n;
    auto next = ranges.upper_bound(start);
    if (next != ranges.begin()) {
      auto held = std::prev(next);
      if (held->second >= start) {
        start = held->first;
        end = std::max(end, held->second);
        next = ranges.erase(held);
      }
    }
    while (next != ranges.end() && next->first <= end) {
      end = std::max(end, next->second);
      next = ranges.erase(next);
    }
    ranges[start] = end;
  }
  bool IsComplete() override {
    std::lock_guard<std::mutex> guard(lock);
    return ranges.size() == 1 && ranges.begin()->first == 0 && ranges.begin()->second >= size;
  }
  uint64_t HeldBytes() {
    std::lock_guard<std::mutex> guard(lock);
    uint64_t total = 0;
    for (auto &r : ranges) {
      total += r.second - r.first;
    }
    return total;
  }
  bool Matches(uint64_t from, uint64_t to) {
    for (uint64_t i = from; i < to; i++) {
      if (data[i] != PatternByte(i)) {
        return false;
      }
    }
    return true;
  }
  const uint64_t size;
  std::vector<char> data;
  std::atomic<bool> fail_record{false};

private:
  std::mutex lock;
  std::map<uint64_t, uint64_t> ranges;
};

// What the fake servers did, across all sources.
struct World {
  std::atomic<size_t> created{0};
  std::atomic<size_t> opens{0};
  std::atomic<size_t> closes{0};
  std::atomic<uint64_t> bytes_read{0};
  std::atomic<uint64_t> max_end_read{0};
  std::atomic<int> delay_us{0};   // per read call
  std::atomic<bool> hold{false};  // reads block while set (a stalled server)
  // Sources numbered below this refuse their login.
  std::atomic<size_t> refuse_first{0};
  std::atomic<bool> refuse_all{false};
  std::atomic<bool> fatal_open{false};
  // A read that touches [fail_from, fail_to) throws until `fail_budget` throws were made; negative: always.
  std::atomic<uint64_t> fail_from{0}, fail_to{0};
  std::atomic<int> fail_budget{0};
  // Ranges no read may touch (they are held already).
  std::mutex forbidden_lock;
  std::vector<std::pair<uint64_t, uint64_t>> forbidden;
  std::atomic<bool> touched_forbidden{false};
};

class FakeSource : public PrefetchSource {
public:
  FakeSource(World &world_p, size_t id_p, uint64_t size_p) : world(world_p), id(id_p), size(size_p) {}
  void Open() override {
    if (world.fatal_open) {
      throw PrefetchFatalError("file changed");
    }
    if (world.refuse_all || id < world.refuse_first) {
      throw std::runtime_error("login refused");
    }
    world.opens++;
    open = true;
  }
  size_t Read(char *dst, size_t n, uint64_t offset, uint64_t) override {
    CHECK(open);
    while (world.hold) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (world.delay_us > 0) {
      std::this_thread::sleep_for(std::chrono::microseconds(world.delay_us + (rng() % (world.delay_us + 1))));
    }
    const uint64_t end = offset + n;
    if (world.fail_budget != 0 && offset < world.fail_to && end > world.fail_from) {
      if (world.fail_budget > 0) {
        world.fail_budget--;
      }
      throw std::runtime_error("connection reset");
    }
    {
      std::lock_guard<std::mutex> guard(world.forbidden_lock);
      for (auto &f : world.forbidden) {
        if (offset < f.second && end > f.first) {
          world.touched_forbidden = true;
        }
      }
    }
    n = static_cast<size_t>(std::min<uint64_t>(n, size - std::min(size, offset)));
    for (size_t i = 0; i < n; i++) {
      dst[i] = PatternByte(offset + i);
    }
    world.bytes_read += n;
    uint64_t seen = world.max_end_read;
    while (offset + n > seen && !world.max_end_read.compare_exchange_weak(seen, offset + n)) {
    }
    return n;
  }
  void Close() override {
    if (open) {
      world.closes++;
      open = false;
    }
  }

private:
  World &world;
  size_t id;
  uint64_t size;
  bool open = false;
  std::minstd_rand rng{12345};
};

static SFTPPrefetcher::SourceFactory FactoryOf(World &world, uint64_t size) {
  return [&world, size]() -> std::unique_ptr<PrefetchSource> {
    return std::unique_ptr<PrefetchSource>(new FakeSource(world, world.created++, size));
  };
}

static PrefetchConfig SmallConfig(size_t sessions) {
  PrefetchConfig config;
  config.sessions = sessions;
  config.chunk_size = 64 * KiB;
  config.piece_size = 16 * KiB;
  config.max_attempts = 3;
  config.retry_delay_ms = 1;
  return config;
}

// The reader as FetchInto drives it: bytes the copy holds are read from it, the rest are fetched through Acquire. Reads
// up to `stop_at`, checking every byte it takes against the pattern. Returns the position it stopped at.
static std::atomic<int> g_reader_delay_us{0}; // a reader that is slower than the helpers, as a parser is

static uint64_t ReadThrough(SFTPPrefetcher &prefetcher, MemorySink &sink, uint64_t stop_at, bool *fetched_alone = nullptr) {
  uint64_t at = 0;
  while (at < stop_at) {
    if (g_reader_delay_us > 0) {
      std::this_thread::sleep_for(std::chrono::microseconds(g_reader_delay_us));
    }
    const uint64_t held_to = sink.CoveredEnd(at);
    if (held_to > at) {
      const uint64_t to = std::min(held_to, stop_at);
      CHECK(sink.Matches(at, to)); // a byte below the high-water mark is a fetched byte
      at = to;
      continue;
    }
    uint64_t fetch_end = 0;
    if (prefetcher.Acquire(at, fetch_end) == SFTPPrefetcher::Need::Covered) {
      continue;
    }
    CHECK(fetch_end > at);
    const uint64_t to = std::min({fetch_end, sink.NextCoveredStart(at), stop_at});
    std::vector<char> bytes(to - at);
    for (uint64_t i = at; i < to; i++) {
      bytes[i - at] = PatternByte(i);
    }
    sink.Record(bytes.data(), bytes.size(), at);
    if (fetched_alone) {
      *fetched_alone = true;
    }
    at = to;
  }
  return at;
}

static bool WaitFor(const std::function<bool()> &condition, int timeout_ms = 5000) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (!condition()) {
    if (std::chrono::steady_clock::now() > deadline) {
      return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return true;
}

// Chunks come back in any order from several slow helpers; the reader still gets the file in order, byte for byte.
static void TestOrdering() {
  const uint64_t size = 64 * KiB * 40 + 123; // a short last chunk
  MemorySink sink(size);
  World world;
  world.delay_us = 300;
  SFTPPrefetcher prefetcher(SmallConfig(4), sink, FactoryOf(world, size));
  prefetcher.Start();
  CHECK(ReadThrough(prefetcher, sink, size) == size);
  CHECK(sink.IsComplete());
  CHECK(sink.Matches(0, size));
  auto stats = prefetcher.Stop(size);
  CHECK(stats.sessions_connected == 4);
  uint64_t by_helpers = 0;
  size_t busy = 0;
  for (auto bytes : stats.bytes_per_session) {
    by_helpers += bytes;
    busy += bytes > 0;
  }
  CHECK(by_helpers > size / 2); // the helpers, not the reader, carried the transfer
  CHECK(busy >= 2);             // and more than one of them
  CHECK(world.opens == world.closes);
}

// A reader that does not advance holds the window: helpers fetch at most `ahead` chunks past it, and the held map has
// no gap-filling surprises.
static void TestWindowIsBounded() {
  const uint64_t size = 64 * KiB * 200;
  MemorySink sink(size);
  World world;
  auto config = SmallConfig(3);
  SFTPPrefetcher prefetcher(config, sink, FactoryOf(world, size));
  prefetcher.Start();
  uint64_t fetch_end = 0;
  CHECK(prefetcher.Acquire(0, fetch_end) == SFTPPrefetcher::Need::Fetch); // the reader holds chunk 0 and does not read
  CHECK(fetch_end == 64 * KiB);
  // ahead = sessions = 3: chunks 0..2 may be fetched, 0 is the reader's.
  CHECK(WaitFor([&] { return sink.HeldBytes() >= 2 * 64 * KiB; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  CHECK(sink.HeldBytes() == 2 * 64 * KiB);
  CHECK(world.max_end_read <= 3 * 64 * KiB);
  // The reader moves one chunk on: the window moves with it, by one chunk (the reader's own chunk 1 is covered).
  uint64_t later = 0;
  CHECK(prefetcher.Acquire(64 * KiB, later) == SFTPPrefetcher::Need::Covered);
  CHECK(prefetcher.Acquire(3 * 64 * KiB, later) == SFTPPrefetcher::Need::Fetch);
  // Chunk 3 is the reader's now: the helpers take 4 and 5, and nothing past the window.
  CHECK(WaitFor([&] { return world.max_end_read >= 6 * 64 * KiB; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  CHECK(world.max_end_read == 6 * 64 * KiB);
  auto stats = prefetcher.Stop(3 * 64 * KiB);
  CHECK(stats.overshoot == 3 * 64 * KiB);
}

// A chunk whose read fails is tried again on a fresh session and the read goes on.
static void TestRetrySucceeds() {
  const uint64_t size = 64 * KiB * 12;
  MemorySink sink(size);
  World world;
  world.fail_from = 5 * 64 * KiB;
  world.fail_to = 6 * 64 * KiB;
  world.fail_budget = 2; // two failures, the third try works
  world.delay_us = 200;
  g_reader_delay_us = 3000;
  SFTPPrefetcher prefetcher(SmallConfig(2), sink, FactoryOf(world, size));
  prefetcher.Start();
  CHECK(ReadThrough(prefetcher, sink, size) == size);
  CHECK(sink.Matches(0, size));
  auto stats = prefetcher.Stop(size);
  g_reader_delay_us = 0;
  CHECK(stats.retries >= 1);
  CHECK(world.opens > 2); // a fresh session was opened for the retry
  CHECK(world.opens == world.closes);
}

// A chunk that keeps failing ends the read with an error that names the bytes and the attempts.
static void TestRetryLimit() {
  const uint64_t size = 64 * KiB * 12;
  MemorySink sink(size);
  World world;
  world.delay_us = 200;
  world.fail_from = 5 * 64 * KiB;
  world.fail_to = 6 * 64 * KiB;
  world.fail_budget = -1;
  g_reader_delay_us = 3000;
  SFTPPrefetcher prefetcher(SmallConfig(2), sink, FactoryOf(world, size));
  prefetcher.Start();
  std::string message;
  try {
    ReadThrough(prefetcher, sink, size);
  } catch (const std::runtime_error &e) {
    message = e.what();
  }
  g_reader_delay_us = 0;
  CHECK(message.find("prefetching bytes 327680-393216 failed after 3 attempts") != std::string::npos);
  CHECK(message.find("connection reset") != std::string::npos);
  prefetcher.Stop(0);
  CHECK(world.opens == world.closes);
}

// A read that stops early (a LIMIT) stops the helpers: they do not download the rest, and every session is closed.
static void TestEarlyStop() {
  const uint64_t size = 64 * KiB * 4000; // 250 MiB: far more than the window
  MemorySink sink(size);
  World world;
  world.delay_us = 100;
  auto config = SmallConfig(4);
  SFTPPrefetcher prefetcher(config, sink, FactoryOf(world, size));
  prefetcher.Start();
  const uint64_t stop_at = 3 * 64 * KiB;
  ReadThrough(prefetcher, sink, stop_at);
  auto stats = prefetcher.Stop(stop_at);
  const uint64_t after_stop = world.bytes_read;
  // At most max_ahead (16) chunks past the reader, and whatever pieces were in flight.
  CHECK(world.max_end_read <= stop_at + 16 * 64 * KiB + 4 * 16 * KiB);
  CHECK(stats.overshoot <= 16 * 64 * KiB);
  CHECK(world.opens == world.closes);
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  CHECK(world.bytes_read == after_stop); // nothing is fetched after Stop returns
  CHECK(!sink.IsComplete());
}

// Stopping while every helper is blocked inside a read still returns once the reads do.
static void TestStopWhileBusy() {
  const uint64_t size = 64 * KiB * 100;
  MemorySink sink(size);
  World world;
  world.hold = true;
  SFTPPrefetcher prefetcher(SmallConfig(4), sink, FactoryOf(world, size));
  prefetcher.Start();
  WaitFor([&] { return world.opens == 4; });
  std::thread release([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    world.hold = false;
  });
  prefetcher.Stop(0);
  release.join();
  CHECK(world.opens == world.closes);
}

// Logins the server refuses leave fewer sessions; with none left the reader fetches everything itself.
static void TestFallback() {
  const uint64_t size = 64 * KiB * 20;
  {
    MemorySink sink(size);
    World world;
    world.refuse_first = 2; // the first two logins fail, two sessions remain
    SFTPPrefetcher prefetcher(SmallConfig(4), sink, FactoryOf(world, size));
    prefetcher.Start();
    CHECK(ReadThrough(prefetcher, sink, size) == size);
    CHECK(sink.Matches(0, size));
    auto stats = prefetcher.Stop(size);
    CHECK(stats.sessions_started == 4);
    CHECK(stats.sessions_connected == 2);
  }
  {
    MemorySink sink(size);
    World world;
    world.refuse_all = true;
    SFTPPrefetcher prefetcher(SmallConfig(4), sink, FactoryOf(world, size));
    prefetcher.Start();
    bool alone = false;
    CHECK(ReadThrough(prefetcher, sink, size, &alone) == size);
    CHECK(alone); // the reader fetched it all, as without prefetch
    CHECK(sink.Matches(0, size));
    auto stats = prefetcher.Stop(size);
    CHECK(stats.sessions_connected == 0);
    CHECK(world.bytes_read == 0);
  }
}

// A file that is not the one the copy began from fails the read, with no retry.
static void TestFatalOpen() {
  const uint64_t size = 64 * KiB * 8;
  MemorySink sink(size);
  World world;
  world.fatal_open = true;
  SFTPPrefetcher prefetcher(SmallConfig(2), sink, FactoryOf(world, size));
  prefetcher.Start();
  std::string message;
  try {
    ReadThrough(prefetcher, sink, size);
  } catch (const std::runtime_error &e) {
    message = e.what();
  }
  CHECK(message == "file changed");
  prefetcher.Stop(0);
}

// A copy that cannot be written fails the read at once; it is not retried.
static void TestRecordFailure() {
  const uint64_t size = 64 * KiB * 8;
  MemorySink sink(size);
  World world;
  world.delay_us = 500;
  sink.fail_record = true;
  SFTPPrefetcher prefetcher(SmallConfig(2), sink, FactoryOf(world, size));
  prefetcher.Start();
  uint64_t fetch_end = 0;
  std::string message;
  try {
    prefetcher.Acquire(0, fetch_end); // may already see the failure, when the helpers are quick
    uint64_t again = 0;
    for (int i = 0; i < 5000 && message.empty(); i++) {
      prefetcher.Acquire(2 * 64 * KiB, again); // a chunk a helper is writing
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  } catch (const std::runtime_error &e) {
    message = e.what();
  }
  CHECK(message == "disk full");
  CHECK(prefetcher.Stop(0).retries == 0);
}

// Helpers fetch what the copy lacks: ranges it holds (the reader's own fetches) are not read again.
static void TestHeldRangesAreNotRefetched() {
  const uint64_t size = 64 * KiB * 8;
  MemorySink sink(size);
  World world;
  std::vector<char> bytes(20 * KiB);
  for (size_t i = 0; i < bytes.size(); i++) {
    bytes[i] = PatternByte(64 * KiB + 8 * KiB + i);
  }
  sink.Record(bytes.data(), bytes.size(), 64 * KiB + 8 * KiB); // inside chunk 1
  world.forbidden.push_back({64 * KiB + 8 * KiB, 64 * KiB + 28 * KiB});
  world.delay_us = 300;
  g_reader_delay_us = 2000;
  SFTPPrefetcher prefetcher(SmallConfig(2), sink, FactoryOf(world, size));
  prefetcher.Start();
  CHECK(ReadThrough(prefetcher, sink, size) == size);
  g_reader_delay_us = 0;
  CHECK(sink.Matches(0, size));
  prefetcher.Stop(size);
  CHECK(world.bytes_read > 0); // the helpers did fetch
  CHECK(!world.touched_forbidden);
}

// After a far seek (Pause) helpers claim nothing until the reader asks again, and then the window is at its new position.
static void TestPauseAndSeek() {
  const uint64_t size = 64 * KiB * 100;
  MemorySink sink(size);
  World world;
  SFTPPrefetcher prefetcher(SmallConfig(2), sink, FactoryOf(world, size));
  prefetcher.Pause();
  prefetcher.Start();
  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  CHECK(world.bytes_read == 0);
  uint64_t fetch_end = 0;
  const uint64_t far = 64 * KiB * 60;
  CHECK(prefetcher.Acquire(far, fetch_end) == SFTPPrefetcher::Need::Fetch);
  CHECK(fetch_end == far + 64 * KiB);
  CHECK(WaitFor([&] { return sink.HeldBytes() >= 64 * KiB; }));
  prefetcher.Stop(far);
  CHECK(world.max_end_read <= far + 16 * 64 * KiB); // nothing near the start of the file was fetched
  CHECK(sink.CoveredEnd(0) == 0);
}

// A reader that outruns the helpers waits for the chunk a helper has; the stall is counted.
static void TestReaderWaitsForHelper() {
  const uint64_t size = 64 * KiB * 30;
  MemorySink sink(size);
  World world;
  world.delay_us = 2000;
  SFTPPrefetcher prefetcher(SmallConfig(3), sink, FactoryOf(world, size));
  prefetcher.Start();
  uint64_t fetch_end = 0;
  CHECK(prefetcher.Acquire(0, fetch_end) == SFTPPrefetcher::Need::Fetch);
  std::vector<char> chunk0(64 * KiB);
  for (size_t i = 0; i < chunk0.size(); i++) {
    chunk0[i] = PatternByte(i);
  }
  sink.Record(chunk0.data(), chunk0.size(), 0);
  // Chunk 1 is a helper's, and still being fetched: the reader waits for it rather than fetching it too.
  CHECK(WaitFor([&] { return world.bytes_read > 0; }));
  const uint64_t before = world.bytes_read;
  CHECK(before > 0);
  // Every byte of chunk 1 comes from the helper: Acquire never hands the chunk to the reader.
  while (sink.CoveredEnd(64 * KiB) < 2 * 64 * KiB) {
    CHECK(prefetcher.Acquire(sink.CoveredEnd(64 * KiB), fetch_end) == SFTPPrefetcher::Need::Covered);
  }
  auto stats = prefetcher.Stop(2 * 64 * KiB);
  CHECK(stats.reader_stalls >= 1);
}

// The setting's range: 0 (off) to 8; a negative value is off and a larger one is the limit.
static void TestSessionClamp() {
  CHECK(ClampPrefetchSessions(-5) == 0);
  CHECK(ClampPrefetchSessions(0) == 0);
  CHECK(ClampPrefetchSessions(4) == 4);
  CHECK(ClampPrefetchSessions(8) == 8);
  CHECK(ClampPrefetchSessions(9) == 8);
  CHECK(ClampPrefetchSessions(16) == 8);
  CHECK(ClampPrefetchSessions(1000000) == 8);
}

// ---- Single pass (no tee): the prefetcher fills a bounded in-memory window --------------------------------------------

// The reader as FetchInto drives it with a window: bytes the window holds are copied out (and checked against the
// pattern), the rest are fetched by the reader itself. The window keeps only the chunks from the reader's chunk on.
static uint64_t ReadThroughWindow(SFTPPrefetcher &prefetcher, WindowPrefetchSink &window, uint64_t chunk_size, size_t ahead,
                                  uint64_t stop_at, uint64_t *delivered_out = nullptr, bool *fetched_alone = nullptr) {
  uint64_t at = 0;
  std::vector<char> bytes;
  while (at < stop_at) {
    if (g_reader_delay_us > 0) {
      std::this_thread::sleep_for(std::chrono::microseconds(g_reader_delay_us));
    }
    window.Retain(at / chunk_size, at / chunk_size + ahead);
    const uint64_t held_to = window.CoveredEnd(at);
    if (held_to > at) {
      const uint64_t to = std::min(held_to, stop_at);
      bytes.resize(to - at);
      window.ReadLocal(bytes.data(), bytes.size(), at);
      for (uint64_t i = at; i < to; i++) {
        CHECK(bytes[i - at] == PatternByte(i)); // delivered in order, byte for byte
      }
      at = to;
      continue;
    }
    uint64_t fetch_end = 0;
    if (prefetcher.Acquire(at, fetch_end) == SFTPPrefetcher::Need::Covered) {
      continue;
    }
    CHECK(fetch_end > at);
    at = std::min(fetch_end, stop_at); // the reader fetched [at, to) itself: it is delivered, not recorded
    if (fetched_alone) {
      *fetched_alone = true;
    }
  }
  if (delivered_out) {
    *delivered_out = at;
  }
  return at;
}

static PrefetchConfig WindowConfig(size_t sessions) {
  auto config = SmallConfig(sessions);
  config.initial_ahead = config.max_ahead = 2 * sessions; // memory: sessions x chunk x 2
  return config;
}

// The window delivers the file in order, byte for byte, and never holds more than 2 x sessions chunks.
static void TestWindowOrderAndBound() {
  const uint64_t size = 64 * KiB * 80 + 777;
  const size_t sessions = 3;
  WindowPrefetchSink window(size, 64 * KiB);
  World world;
  world.delay_us = 300;
  g_reader_delay_us = 400; // a reader slower than the helpers: they run to the end of the window and wait there
  SFTPPrefetcher prefetcher(WindowConfig(sessions), window, FactoryOf(world, size));
  prefetcher.Start();
  CHECK(ReadThroughWindow(prefetcher, window, 64 * KiB, 2 * sessions, size) == size);
  g_reader_delay_us = 0;
  auto stats = prefetcher.Stop(size);
  CHECK(window.PeakChunks() <= 2 * sessions);
  CHECK(window.PeakChunks() >= sessions); // and the helpers did fill it
  uint64_t by_helpers = 0;
  for (auto bytes : stats.bytes_per_session) {
    by_helpers += bytes;
  }
  CHECK(by_helpers > size / 2);
  CHECK(world.opens == world.closes);
}

// A reader that does not move holds the window: helpers fetch at most 2 x sessions chunks past it.
static void TestWindowDoesNotRunAway() {
  const uint64_t size = 64 * KiB * 400;
  const size_t sessions = 4;
  WindowPrefetchSink window(size, 64 * KiB);
  World world;
  SFTPPrefetcher prefetcher(WindowConfig(sessions), window, FactoryOf(world, size));
  prefetcher.Start();
  uint64_t fetch_end = 0;
  CHECK(prefetcher.Acquire(0, fetch_end) == SFTPPrefetcher::Need::Fetch); // the reader sits in chunk 0
  CHECK(WaitFor([&] { return world.max_end_read >= 8 * 64 * KiB; }));
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  CHECK(world.max_end_read == 8 * 64 * KiB); // chunks 1..7, nothing past the window of 8
  CHECK(window.PeakChunks() <= 8);
  prefetcher.Stop(0);
}

// A read that stops (a LIMIT) stops the helpers: what was fetched is within the window, nothing after Stop.
static void TestWindowCancel() {
  const uint64_t size = 64 * KiB * 4000;
  const size_t sessions = 4;
  WindowPrefetchSink window(size, 64 * KiB);
  World world;
  world.delay_us = 100;
  SFTPPrefetcher prefetcher(WindowConfig(sessions), window, FactoryOf(world, size));
  prefetcher.Start();
  const uint64_t stop_at = 3 * 64 * KiB;
  ReadThroughWindow(prefetcher, window, 64 * KiB, 2 * sessions, stop_at);
  prefetcher.Stop(stop_at);
  const uint64_t after = world.bytes_read;
  CHECK(world.max_end_read <= stop_at + (2 * sessions + 1) * 64 * KiB);
  CHECK(world.opens == world.closes);
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  CHECK(world.bytes_read == after);
}

// A failed range is retried; a range that keeps failing fails the read; refused logins leave fewer sessions, down to the
// reader alone.
static void TestWindowRetryAndFallback() {
  const uint64_t size = 64 * KiB * 24;
  {
    WindowPrefetchSink window(size, 64 * KiB);
    World world;
    world.delay_us = 200;
    world.fail_from = 6 * 64 * KiB;
    world.fail_to = 7 * 64 * KiB;
    world.fail_budget = 2;
    g_reader_delay_us = 3000;
    SFTPPrefetcher prefetcher(WindowConfig(2), window, FactoryOf(world, size));
    prefetcher.Start();
    CHECK(ReadThroughWindow(prefetcher, window, 64 * KiB, 4, size) == size);
    g_reader_delay_us = 0;
    CHECK(prefetcher.Stop(size).retries >= 1);
  }
  {
    WindowPrefetchSink window(size, 64 * KiB);
    World world;
    world.delay_us = 200;
    world.fail_from = 6 * 64 * KiB;
    world.fail_to = 7 * 64 * KiB;
    world.fail_budget = -1;
    g_reader_delay_us = 3000;
    SFTPPrefetcher prefetcher(WindowConfig(2), window, FactoryOf(world, size));
    prefetcher.Start();
    std::string message;
    try {
      ReadThroughWindow(prefetcher, window, 64 * KiB, 4, size);
    } catch (const std::runtime_error &e) {
      message = e.what();
    }
    g_reader_delay_us = 0;
    CHECK(message.find("failed after 3 attempts") != std::string::npos);
    prefetcher.Stop(0);
  }
  {
    WindowPrefetchSink window(size, 64 * KiB);
    World world;
    world.refuse_first = 2;
    SFTPPrefetcher prefetcher(WindowConfig(4), window, FactoryOf(world, size));
    prefetcher.Start();
    CHECK(ReadThroughWindow(prefetcher, window, 64 * KiB, 8, size) == size);
    CHECK(prefetcher.Stop(size).sessions_connected == 2);
  }
  {
    WindowPrefetchSink window(size, 64 * KiB);
    World world;
    world.refuse_all = true;
    SFTPPrefetcher prefetcher(WindowConfig(4), window, FactoryOf(world, size));
    prefetcher.Start();
    bool alone = false;
    CHECK(ReadThroughWindow(prefetcher, window, 64 * KiB, 8, size, nullptr, &alone) == size);
    CHECK(alone); // the reader fetched every chunk: one stream, as before
    CHECK(prefetcher.Stop(size).sessions_connected == 0);
    CHECK(world.bytes_read == 0);
  }
}

// The window itself: appends in order, drops what the reader passed, ignores bytes of dropped chunks.
static void TestWindowSink() {
  WindowPrefetchSink window(64 * KiB * 4 + 10, 64 * KiB);
  std::vector<char> bytes(64 * KiB);
  for (size_t i = 0; i < bytes.size(); i++) {
    bytes[i] = PatternByte(i);
  }
  window.Record(bytes.data(), 1000, 0);
  CHECK(window.CoveredEnd(0) == 1000);
  CHECK(window.CoveredEnd(1000) == 1000);
  window.Record(bytes.data() + 500, 1500, 500); // overlaps what is held: the new part is appended
  CHECK(window.CoveredEnd(0) == 2000);
  bool gap_refused = false;
  try {
    window.Record(bytes.data(), 100, 5000); // a gap in a chunk
  } catch (const std::runtime_error &) {
    gap_refused = true;
  }
  CHECK(gap_refused);
  window.Retain(1, 3); // chunk 0 is dropped
  CHECK(window.CoveredEnd(0) == 0);
  window.Record(bytes.data(), 100, 2000); // late bytes of a dropped chunk are discarded, not an error
  CHECK(window.CoveredEnd(0) == 0);
  CHECK(window.CoveredEnd(64 * KiB * 4) == 64 * KiB * 4);
}

int main() {
  const std::pair<const char *, void (*)()> tests[] = {
      {"ordering", TestOrdering},
      {"window is bounded", TestWindowIsBounded},
      {"retry succeeds", TestRetrySucceeds},
      {"retry limit", TestRetryLimit},
      {"early stop", TestEarlyStop},
      {"stop while busy", TestStopWhileBusy},
      {"fallback", TestFallback},
      {"fatal open", TestFatalOpen},
      {"record failure", TestRecordFailure},
      {"held ranges are not refetched", TestHeldRangesAreNotRefetched},
      {"pause and seek", TestPauseAndSeek},
      {"reader waits for helper", TestReaderWaitsForHelper},
      {"session clamp", TestSessionClamp},
      {"window sink", TestWindowSink},
      {"window order and bound", TestWindowOrderAndBound},
      {"window does not run away", TestWindowDoesNotRunAway},
      {"window cancel", TestWindowCancel},
      {"window retry and fallback", TestWindowRetryAndFallback},
  };
  for (const auto &test : tests) {
    const auto start = std::chrono::steady_clock::now();
    test.second();
    const auto ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
    std::printf("ok   %-32s %lld ms\n", test.first, static_cast<long long>(ms));
  }
  std::printf("%d checks passed\n", g_checks.load());
  return 0;
}
