#include "blocking_queue.hpp"

#include <chrono>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

// 模拟生产者：生产 N 条消息后关闭队列
void producer(BlockingQueue<std::string>& queue, int messageCount) {
    for (int i = 1; i <= messageCount; ++i) {
        std::string msg = "消息-" + std::to_string(i);
        queue.push(msg);
        std::cout << "[生产者] 推入: " << msg << "\n";
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    std::cout << "[生产者] 生产完毕，关闭队列\n";
    queue.shutdown();
}

// 模拟消费者：阻塞读取，直到队列关闭且为空
void consumer(BlockingQueue<std::string>& queue, int consumerId) {
    while (true) {
        auto item = queue.pop(); // 队列空时阻塞在此

        if (!item.has_value()) {
            // 队列已关闭且排空，退出
            std::cout << "[消费者-" << consumerId << "] 队列已关闭，退出\n";
            break;
        }

        std::cout << "[消费者-" << consumerId << "] 消费: " << item.value() << "\n";
        // 模拟处理耗时
        std::this_thread::sleep_for(std::chrono::milliseconds(120));
    }
}

int main() {
    // 队列容量限制为 5（可选），0 表示无限制
    BlockingQueue<std::string> queue(5);

    constexpr int CONSUMER_COUNT = 3;
    constexpr int MESSAGE_COUNT  = 12;

    // 启动多个消费者线程
    std::vector<std::thread> consumers;
    consumers.reserve(CONSUMER_COUNT);
    for (int i = 1; i <= CONSUMER_COUNT; ++i) {
        consumers.emplace_back(consumer, std::ref(queue), i);
    }

    // 启动单个生产者线程
    std::thread producerThread(producer, std::ref(queue), MESSAGE_COUNT);

    // 等待所有线程完成
    producerThread.join();
    for (auto& t : consumers) {
        t.join();
    }

    std::cout << "\n所有线程已退出，程序结束\n";
    return 0;
}
