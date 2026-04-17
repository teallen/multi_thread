#pragma once

#include <condition_variable>
#include <deque>
#include <mutex>
#include <optional>
#include <stdexcept>

/**
 * @brief 线程安全的阻塞队列
 *
 * 支持多消费者 + 单生产者场景：
 *  - 队列为空时，消费者自动阻塞，直到有新数据或队列被关闭
 *  - 队列满时（可选容量限制），生产者自动阻塞
 *  - 支持优雅关闭：关闭后消费者会排空剩余数据后退出
 *
 * @tparam T 队列元素类型
 */
template <typename T>
class BlockingQueue {
public:
    /**
     * @param maxSize 队列最大容量，0 表示无限制
     */
    explicit BlockingQueue(std::size_t maxSize = 0)
        : _maxSize(maxSize), _shutdown(false) {}

    // 禁止拷贝，允许移动
    BlockingQueue(const BlockingQueue&) = delete;
    BlockingQueue& operator=(const BlockingQueue&) = delete;

    /**
     * @brief 生产者：将元素推入队列（队列满时阻塞，关闭后抛出异常）
     */
    void push(T value) {
        std::unique_lock<std::mutex> lock(_mutex);

        // 队列满时等待消费者消费（有容量限制时生效）
        _notFull.wait(lock, [this] {
            return _shutdown || (_maxSize == 0 || _queue.size() < _maxSize);
        });

        if (_shutdown) {
            throw std::runtime_error("BlockingQueue: 队列已关闭，无法写入");
        }

        _queue.push_back(std::move(value));
        _notEmpty.notify_one(); // 唤醒一个等待的消费者
    }

    /**
     * @brief 消费者：从队列中取出一个元素（队列空时阻塞）
     *
     * @return std::optional<T>
     *         - 有值：成功取到数据
     *         - std::nullopt：队列已关闭且为空，消费者应退出
     */
    std::optional<T> pop() {
        std::unique_lock<std::mutex> lock(_mutex);

        // 队列为空时阻塞，直到有数据或队列关闭
        _notEmpty.wait(lock, [this] {
            return _shutdown || !_queue.empty();
        });

        // 队列关闭且已排空 → 通知消费者退出
        if (_queue.empty()) {
            return std::nullopt;
        }

        T value = std::move(_queue.front());
        _queue.pop_front();

        _notFull.notify_one(); // 唤醒可能阻塞的生产者
        return value;
    }

    /**
     * @brief 消费者：尝试非阻塞取元素（立即返回）
     *
     * @return std::optional<T> 无数据时返回 std::nullopt
     */
    std::optional<T> tryPop() {
        std::lock_guard<std::mutex> lock(_mutex);

        if (_queue.empty()) {
            return std::nullopt;
        }

        T value = std::move(_queue.front());
        _queue.pop_front();
        _notFull.notify_one();
        return value;
    }

    /**
     * @brief 关闭队列
     *
     * 关闭后：
     *  - 生产者 push() 抛出异常
     *  - 消费者 pop() 会排空队列中剩余数据后返回 nullopt
     */
    void shutdown() {
        {
            std::lock_guard<std::mutex> lock(_mutex);
            _shutdown = true;
        }
        _notEmpty.notify_all(); // 唤醒所有阻塞的消费者
        _notFull.notify_all();  // 唤醒阻塞的生产者
    }

    [[nodiscard]] std::size_t size() const {
        std::lock_guard<std::mutex> lock(_mutex);
        return _queue.size();
    }

    [[nodiscard]] bool empty() const {
        std::lock_guard<std::mutex> lock(_mutex);
        return _queue.empty();
    }

    [[nodiscard]] bool isShutdown() const {
        std::lock_guard<std::mutex> lock(_mutex);
        return _shutdown;
    }

private:
    mutable std::mutex      _mutex;
    std::condition_variable _notEmpty; // 队列非空条件：唤醒消费者
    std::condition_variable _notFull;  // 队列未满条件：唤醒生产者

    std::deque<T> _queue;
    std::size_t   _maxSize;
    bool          _shutdown;
};
