#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <future>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace tp {

class thread_pool {
public:
    explicit thread_pool(std::size_t threads = 0) {
        if (threads == 0) {
            threads = std::thread::hardware_concurrency();
            if (threads == 0) threads = 4;
        }
        workers_.reserve(threads);
        for (std::size_t i = 0; i < threads; ++i)
            workers_.emplace_back([this] { run(); });
    }

    ~thread_pool() {
        {
            std::lock_guard<std::mutex> lk(mtx_);
            stopping_ = true;
        }
        ready_.notify_all();
        for (auto& w : workers_)
            if (w.joinable()) w.join();
    }

    thread_pool(const thread_pool&) = delete;
    thread_pool& operator=(const thread_pool&) = delete;

    template <class Fn, class... Args>
    auto submit(Fn&& fn, Args&&... args)
        -> std::future<std::invoke_result_t<Fn, Args...>> {
        using ret = std::invoke_result_t<Fn, Args...>;

        auto job = std::make_shared<std::packaged_task<ret()>>(
            [fn = std::forward<Fn>(fn),
             args = std::make_tuple(std::forward<Args>(args)...)]() mutable -> ret {
                return std::apply(std::move(fn), std::move(args));
            });

        std::future<ret> result = job->get_future();
        {
            std::lock_guard<std::mutex> lk(mtx_);
            if (stopping_) throw std::runtime_error("submit on stopped pool");
            queue_.emplace([job] { (*job)(); });
        }
        ready_.notify_one();
        return result;
    }

    void wait_idle() {
        std::unique_lock<std::mutex> lk(mtx_);
        idle_.wait(lk, [this] { return queue_.empty() && active_ == 0; });
    }

    std::size_t size() const { return workers_.size(); }

private:
    void run() {
        for (;;) {
            std::function<void()> job;
            {
                std::unique_lock<std::mutex> lk(mtx_);
                ready_.wait(lk, [this] { return stopping_ || !queue_.empty(); });
                if (queue_.empty()) return;  // only when stopping
                job = std::move(queue_.front());
                queue_.pop();
                ++active_;
            }

            job();

            std::lock_guard<std::mutex> lk(mtx_);
            if (--active_ == 0 && queue_.empty()) idle_.notify_all();
        }
    }

    std::vector<std::thread> workers_;
    std::queue<std::function<void()>> queue_;
    mutable std::mutex mtx_;
    std::condition_variable ready_;
    std::condition_variable idle_;
    std::size_t active_ = 0;
    bool stopping_ = false;
};

}  // namespace tp
