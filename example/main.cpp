#include <chrono>
#include <iostream>
#include <vector>

#include "thread_pool.hpp"

static unsigned long long count_primes(int lo, int hi) {
    unsigned long long n = 0;
    for (int x = lo; x < hi; ++x) {
        if (x < 2) continue;
        bool prime = true;
        for (int d = 2; (long long)d * d <= x; ++d) {
            if (x % d == 0) { prime = false; break; }
        }
        if (prime) ++n;
    }
    return n;
}

int main() {
    tp::thread_pool pool;
    std::cout << "workers: " << pool.size() << "\n";

    const int range = 2'000'000;
    const int chunks = 16;
    const int step = range / chunks;

    auto t0 = std::chrono::steady_clock::now();

    std::vector<std::future<unsigned long long>> parts;
    for (int i = 0; i < chunks; ++i)
        parts.push_back(pool.submit(count_primes, i * step, (i + 1) * step));

    unsigned long long total = 0;
    for (auto& f : parts) total += f.get();

    auto t1 = std::chrono::steady_clock::now();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();

    std::cout << "primes below " << range << ": " << total << "\n";
    std::cout << "elapsed: " << ms << " ms\n";

    int fired = 0;
    for (int i = 0; i < 1000; ++i)
        pool.submit([&fired] { static std::mutex m; std::lock_guard<std::mutex> g(m); ++fired; });
    pool.wait_idle();
    std::cout << "fired " << fired << " fire-and-forget tasks\n";
    return 0;
}
