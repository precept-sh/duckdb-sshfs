#include "sshfs_tee.hpp"
#include "duckdb/common/exception.hpp"
#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <unistd.h>

namespace duckdb {

TeeCopy::TeeCopy(string copy_path_p, string source_url_p, idx_t size_p)
    : copy_path(std::move(copy_path_p)), source_url(std::move(source_url_p)),
      size(size_p), partial_path(copy_path + ".partial") {
  // 0600, as every run copy is. An empty file has nothing to fetch: it is whole at once.
  data_fd = ::open(size == 0 ? copy_path.c_str() : partial_path.c_str(),
                   O_RDWR | O_CREAT | O_TRUNC, 0600);
  if (data_fd < 0) {
    throw IOException("Cannot create the local copy %s: %s", copy_path,
                      std::strerror(errno));
  }
  ranges_fd = ::open((copy_path + ".ranges").c_str(),
                     O_WRONLY | O_CREAT | O_TRUNC | O_APPEND, 0600);
  complete = size == 0;
}

TeeCopy::~TeeCopy() {
  if (data_fd >= 0) {
    ::close(data_fd);
  }
  if (ranges_fd >= 0) {
    ::close(ranges_fd);
  }
}

bool TeeCopy::IsComplete() {
  std::lock_guard<std::mutex> guard(lock);
  return complete;
}

idx_t TeeCopy::CoveredEnd(idx_t offset) {
  std::lock_guard<std::mutex> guard(lock);
  auto next = ranges.upper_bound(offset);
  if (next == ranges.begin()) {
    return offset;
  }
  auto held = std::prev(next);
  return held->second > offset ? held->second : offset;
}

idx_t TeeCopy::NextCoveredStart(idx_t offset) {
  std::lock_guard<std::mutex> guard(lock);
  auto next = ranges.upper_bound(offset);
  return next == ranges.end() ? size : std::min<idx_t>(next->first, size);
}

void TeeCopy::ReadLocal(char *dst, size_t n, idx_t offset) {
  size_t done = 0;
  while (done < n) {
    ssize_t got = ::pread(data_fd, dst + done, n - done,
                          static_cast<off_t>(offset + done));
    if (got < 0 && errno == EINTR) {
      continue;
    }
    if (got <= 0) {
      throw IOException("Cannot read the local copy %s at %llu: %s", copy_path,
                        static_cast<unsigned long long>(offset + done),
                        got < 0 ? std::strerror(errno) : "it is shorter than its ranges");
    }
    done += static_cast<size_t>(got);
  }
}

void TeeCopy::Record(const char *src, size_t n, idx_t offset) {
  if (n == 0) {
    return;
  }
  // The bytes first, then the range: a range held is always a range written.
  size_t done = 0;
  while (done < n) {
    ssize_t put = ::pwrite(data_fd, src + done, n - done,
                           static_cast<off_t>(offset + done));
    if (put < 0 && errno == EINTR) {
      continue;
    }
    if (put < 0) {
      throw IOException("Cannot write the local copy %s: %s", copy_path,
                        std::strerror(errno));
    }
    done += static_cast<size_t>(put);
  }

  std::lock_guard<std::mutex> guard(lock);
  if (complete) {
    return;
  }
  idx_t start = offset;
  idx_t end = offset + n;
  if (ranges_fd >= 0) {
    // The sidecar is a record for whoever looks, not what the reads rely on.
    char line[64];
    int len = std::snprintf(line, sizeof(line), "%llu %llu\n",
                            static_cast<unsigned long long>(start),
                            static_cast<unsigned long long>(end));
    if (len > 0 && ::write(ranges_fd, line, static_cast<size_t>(len)) < 0) {
      ::close(ranges_fd);
      ranges_fd = -1;
    }
  }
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

  if (ranges.size() == 1 && start == 0 && end >= size) {
    if (::rename(partial_path.c_str(), copy_path.c_str()) != 0) {
      throw IOException("Cannot finish the local copy %s: %s", copy_path,
                        std::strerror(errno));
    }
    complete = true;
  }
}

} // namespace duckdb
