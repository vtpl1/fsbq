#include "shared_types.hpp"
#include <boost/interprocess/shared_memory_object.hpp>
#include <boost/interprocess/mapped_region.hpp>
#include <spdlog/spdlog.h>
#include <cassert>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <thread>

namespace bip = boost::interprocess;
using namespace fsbq;

static int64_t now_us() {
    return std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

static Metadata make_metadata(uint64_t seq) {
    Metadata m{};
    m.sequence_id  = seq;
    m.timestamp_us = now_us();
    std::snprintf(m.source, sizeof(m.source), "writer");
    std::snprintf(m.topic,  sizeof(m.topic),  "sensor_%04u", (unsigned)(seq % 100));
    m.value        = (double)seq * 0.001;
    m.flags        = (seq % 7 == 0) ? 0x1u : 0x0u;
    return m;
}

// Opens overflow file in append mode; file is created on first call.
static void spill_to_file(const Metadata& m) {
    std::ofstream ofs(OVERFLOW_FILE, std::ios::binary | std::ios::app);
    ofs.write(reinterpret_cast<const char*>(&m), sizeof(Metadata));
    // ofstream flush on close -- data must be on disk before overflow_write increments
}

int main() {
    spdlog::set_pattern("[%H:%M:%S.%e] [writer] [%l] %v");

    // Remove stale segment from a previous run
    bip::shared_memory_object::remove(SHM_NAME);

    bip::shared_memory_object shm(bip::create_only, SHM_NAME, bip::read_write);
    shm.truncate(static_cast<bip::offset_t>(SHM_SIZE));
    bip::mapped_region region(shm, bip::read_write);

    // Zero-fill then placement-new: atomic members default-construct to 0
    std::memset(region.get_address(), 0, SHM_SIZE);
    auto* state = new (region.get_address()) SharedState{};
    spdlog::info("Shared memory created ({} bytes, ring={} slots)", SHM_SIZE, RING_CAPACITY);

    // Verify lock-free at runtime (insurance against exotic platforms)
    assert(state->writer.write_pos.is_lock_free());
    assert(state->reader.read_pos.is_lock_free());

    for (uint64_t seq = 0; seq < TOTAL_MESSAGES; ++seq) {
        Metadata m = make_metadata(seq);

        // Load own counter with relaxed (we are the only writer)
        uint64_t wp = state->writer.write_pos.load(std::memory_order_relaxed);
        // Acquire-load reader's progress to decide if ring has room
        uint64_t rp = state->reader.read_pos.load(std::memory_order_acquire);

        if (wp - rp < RING_CAPACITY) {
            // Fast path: write into ring, then publish with release
            state->slots[wp & RING_MASK] = m;
            state->writer.write_pos.store(wp + 1, std::memory_order_release);
        } else {
            // Slow path: ring full -> spill to overflow file
            spill_to_file(m);   // data hits disk first
            // Release store: reader acquires this, guaranteeing file is written
            state->writer.overflow_write.fetch_add(1, std::memory_order_release);
            if (seq % 1000 == 0)
                spdlog::warn("Ring full -- spilling seq={} (overflow_write={})",
                             seq, state->writer.overflow_write.load(std::memory_order_relaxed));
        }

        std::this_thread::sleep_for(std::chrono::microseconds(WRITER_SLEEP_US));
    }

    // Signal completion with release so reader observes all prior writes
    state->writer.writer_done.store(true, std::memory_order_release);
    spdlog::info("Sent {} messages, total overflow spilled: {}",
                 TOTAL_MESSAGES, state->writer.overflow_write.load(std::memory_order_relaxed));

    // Spin-wait for reader to drain everything (poll every 50ms)
    while (true) {
        uint64_t rp  = state->reader.read_pos.load(std::memory_order_acquire);
        uint64_t wp  = state->writer.write_pos.load(std::memory_order_relaxed);
        uint64_t ovr = state->reader.overflow_read.load(std::memory_order_acquire);
        uint64_t ovw = state->writer.overflow_write.load(std::memory_order_relaxed);
        if (rp == wp && ovr >= ovw) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    spdlog::info("All messages consumed. Cleaning up.");

    state->~SharedState();
    bip::shared_memory_object::remove(SHM_NAME);
    return 0;
}
