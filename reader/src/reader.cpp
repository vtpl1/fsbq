#include "shared_types.hpp"
#include <boost/interprocess/shared_memory_object.hpp>
#include <boost/interprocess/mapped_region.hpp>
#include <spdlog/spdlog.h>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <thread>
#include <vector>

namespace bip = boost::interprocess;
using namespace fsbq;

// Simulate slow processing (the reason overflow exists)
static void process_batch(const std::vector<Metadata>& batch) {
    (void)batch;
    std::this_thread::sleep_for(std::chrono::milliseconds(READER_SLEEP_MS));
}

// Read [already_read, total_written) records from overflow file.
// Seeks to byte offset = already_read * sizeof(Metadata).
// Returns number of records actually read (may be < requested if file I/O fails).
static uint64_t drain_overflow_file(uint64_t already_read, uint64_t total_written) {
    const uint64_t count = total_written - already_read;
    std::ifstream ifs(OVERFLOW_FILE, std::ios::binary);
    if (!ifs) { spdlog::error("Overflow file not found (overflow_write={})", total_written); return 0; }

    ifs.seekg(static_cast<std::streamoff>(already_read * sizeof(Metadata)));
    std::vector<Metadata> batch;
    batch.reserve(static_cast<size_t>(count));
    for (uint64_t i = 0; i < count; ++i) {
        Metadata m{};
        if (!ifs.read(reinterpret_cast<char*>(&m), sizeof(Metadata))) break;
        batch.push_back(m);
    }
    if (!batch.empty()) {
        spdlog::info("Draining {} overflow records (file offset={})", batch.size(), already_read);
        process_batch(batch);
    }
    return static_cast<uint64_t>(batch.size());
}

int main() {
    spdlog::set_pattern("[%H:%M:%S.%e] [reader] [%l] %v");

    // Open shared memory -- retry while writer is starting up
    bip::shared_memory_object shm;
    for (int i = 0; i < 30; ++i) {
        try {
            shm = bip::shared_memory_object(bip::open_only, SHM_NAME, bip::read_write);
            break;
        } catch (...) {
            spdlog::info("Waiting for writer ({}/30)...", i + 1);
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
            if (i == 29) throw;
        }
    }
    bip::mapped_region region(shm, bip::read_write);
    auto* state = static_cast<SharedState*>(region.get_address());
    spdlog::info("Attached to shared memory ({} bytes)", SHM_SIZE);

    uint64_t total = 0;

    while (true) {
        // --- Drain in-memory ring buffer (lock-free) ---
        // Own counter: relaxed load (only reader modifies read_pos)
        uint64_t rp = state->reader.read_pos.load(std::memory_order_relaxed);
        // Acquire-load write_pos: pairs with writer's release store on write_pos
        uint64_t wp = state->writer.write_pos.load(std::memory_order_acquire);

        if (rp < wp) {
            std::vector<Metadata> batch;
            batch.reserve(static_cast<size_t>(wp - rp));
            while (rp < wp) {
                batch.push_back(state->slots[rp & RING_MASK]);
                ++rp;
            }
            // Publish new read position with release (writer polls this)
            state->reader.read_pos.store(rp, std::memory_order_release);
            total += batch.size();
            process_batch(batch);  // slow processing outside any critical section
        }

        // --- Drain overflow file if writer spilled ---
        // Acquire-load overflow_write: pairs with writer's release fetch_add
        uint64_t ov_w = state->writer.overflow_write.load(std::memory_order_acquire);
        uint64_t ov_r = state->reader.overflow_read.load(std::memory_order_relaxed);
        if (ov_r < ov_w) {
            uint64_t consumed = drain_overflow_file(ov_r, ov_w);
            if (consumed > 0) {
                // Publish overflow progress with release (writer polls this)
                state->reader.overflow_read.fetch_add(consumed, std::memory_order_release);
                total += consumed;
            }
        }

        // --- Exit check ---
        bool done = state->writer.writer_done.load(std::memory_order_acquire);
        rp  = state->reader.read_pos.load(std::memory_order_relaxed);
        wp  = state->writer.write_pos.load(std::memory_order_acquire);
        ov_r = state->reader.overflow_read.load(std::memory_order_relaxed);
        ov_w = state->writer.overflow_write.load(std::memory_order_acquire);
        if (done && rp == wp && ov_r >= ov_w) break;

        // Brief yield to avoid 100% CPU spin while waiting for more data
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    spdlog::info("Done. Processed {} total messages.", total);
    std::remove(OVERFLOW_FILE);
    return 0;
}
