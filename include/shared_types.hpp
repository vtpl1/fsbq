#pragma once
#include <atomic>
#include <cstdint>
#include <cstring>

namespace fsbq {

// ---- Metadata payload ----
struct Metadata {
    uint64_t sequence_id;
    int64_t  timestamp_us;   // microseconds since epoch
    char     source[32];
    char     topic[32];
    double   value;
    uint32_t flags;
    uint32_t _pad;           // explicit alignment pad
};
static_assert(sizeof(Metadata) == 96, "layout must match across both processes");

// ---- Ring buffer tuning ----
constexpr size_t RING_CAPACITY = 1024;  // MUST be power of 2
constexpr size_t RING_MASK     = RING_CAPACITY - 1;
constexpr size_t CACHE_LINE    = 64;

// ---- Writer state (one cache line) ----
// Only the writer modifies these. Reader reads them (acquire load).
struct alignas(CACHE_LINE) WriterState {
    std::atomic<uint64_t> write_pos{0};      // next slot to write
    std::atomic<uint64_t> overflow_write{0}; // records spilled to overflow file
    std::atomic<bool>     writer_done{false};
    char _pad[CACHE_LINE - 2*sizeof(uint64_t) - sizeof(bool)];
};
static_assert(sizeof(WriterState) == CACHE_LINE, "WriterState must be exactly one cache line");

// ---- Reader state (separate cache line) ----
// Only the reader modifies these. Writer reads them (acquire load).
struct alignas(CACHE_LINE) ReaderState {
    std::atomic<uint64_t> read_pos{0};       // next slot to read
    std::atomic<uint64_t> overflow_read{0};  // overflow records consumed
    char _pad[CACHE_LINE - 2*sizeof(uint64_t)];
};
static_assert(sizeof(ReaderState) == CACHE_LINE, "ReaderState must be exactly one cache line");

// ---- Shared memory layout ----
struct SharedState {
    WriterState writer;               // cache line 0: writer-owned counters
    ReaderState reader;               // cache line 1: reader-owned counters
    Metadata    slots[RING_CAPACITY]; // ring buffer data
};

constexpr const char* SHM_NAME      = "fsbq_shm_v1";
constexpr size_t      SHM_SIZE      = sizeof(SharedState);
constexpr const char* OVERFLOW_FILE = "fsbq_overflow.bin";

constexpr uint64_t TOTAL_MESSAGES   = 100'000;
constexpr int      WRITER_SLEEP_US  = 100;   // 10k msg/s
constexpr int      READER_SLEEP_MS  = 5;     // reader processes slowly -> forces overflow

} // namespace fsbq
