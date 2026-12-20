#pragma once

#include "duckdb.hpp"
#include <map>
#include <mutex>

namespace duckdb {

// A local copy of one remote file that its first read writes as it goes (a tee).
//
// A caller registers `copy_path` (the name its SQL reads the copy by) with the remote file's URL and size. Until the
// copy is whole, the filesystem answers reads of `copy_path` itself: a range already fetched comes from the local file,
// any other is fetched from the remote and written at its own offset, so the first pass costs what a read of the remote
// costs, and a later pass costs only the ranges the first did not reach. Every range fetched is held in `ranges` (the
// 4 MiB read-ahead windows count, as they are what is fetched) and appended to `<copy_path>.ranges`, one
// "<start> <end>" line each, half-open. The bytes go to `<copy_path>.partial`, which becomes `copy_path` when the
// ranges cover [0, size): a file at `copy_path` is always the whole file, and a read never sees a short one.
class TeeCopy {
public:
  TeeCopy(string copy_path, string source_url, idx_t size);
  ~TeeCopy();

  const string copy_path;
  const string source_url;
  const idx_t size;

  bool IsComplete();
  // The end of the fetched range holding `offset`, or `offset` when none does.
  idx_t CoveredEnd(idx_t offset);
  // The start of the first fetched range after `offset`, or `size` when none follows.
  idx_t NextCoveredStart(idx_t offset);
  // Reads `n` bytes at `offset` from the local file; the range must be covered.
  void ReadLocal(char *dst, size_t n, idx_t offset);
  // Writes `n` fetched bytes at `offset` and marks them held; renames the file into place once nothing is missing.
  void Record(const char *src, size_t n, idx_t offset);

private:
  string partial_path;
  std::mutex lock;
  std::map<idx_t, idx_t> ranges; // start -> end, disjoint and merged
  bool complete = false;
  int data_fd = -1;
  int ranges_fd = -1;
};

} // namespace duckdb
