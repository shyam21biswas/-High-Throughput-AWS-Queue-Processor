#include <aws/core/Aws.h>
#include <aws/core/utils/logging/LogLevel.h>
#include <aws/sqs/SQSClient.h>
#include <aws/sqs/model/ReceiveMessageRequest.h>
#include <aws/sqs/model/DeleteMessageRequest.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/model/PutObjectRequest.h>

#include <spdlog/spdlog.h>

#include <thread>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <vector>
#include <atomic>
#include <string>
#include <iostream>
#include <sstream>
#include <chrono>   // for sleep_for
#include <map>      // for message attributes map (safe to add)
#include <cstdlib>  // for std::stoi (usually included indirectly, but safe)
struct Task {
    int priority;  // lower number = higher priority
    Aws::SQS::Model::Message message;
};

struct TaskCompare {
    bool operator()(const Task& a, const Task& b) const {
        return a.priority > b.priority;  // min-heap on priority
    }
};

int main(int argc, char** argv) {
    Aws::SDKOptions options;
    Aws::InitAPI(options);

    // Configuration from environment variables
    const char* region = std::getenv("AWS_REGION");
    const char* queue_url = std::getenv("QUEUE_URL");
    const char* bucket = std::getenv("BUCKET_NAME");
    if (!region || !queue_url || !bucket) {
        spdlog::error("Missing env vars: AWS_REGION, QUEUE_URL, BUCKET_NAME");
        return 1;
    }

    Aws::Client::ClientConfiguration clientConfig;
    clientConfig.region = region;
    clientConfig.maxConnections = 100;  // High-throughput tuning

    Aws::SQS::SQSClient sqs(clientConfig);
    Aws::S3::S3Client s3(clientConfig);

    std::priority_queue<Task, std::vector<Task>, TaskCompare> tasks;
    std::mutex mtx;
    std::condition_variable cv;
    std::atomic<bool> running{true};

    int num_workers = std::thread::hardware_concurrency();
    spdlog::info("Starting {} worker threads", num_workers);

    // Worker threads
    std::vector<std::thread> workers;
    for (int i = 0; i < num_workers; ++i) {
        workers.emplace_back([&]() {
            while (running) {
                Task task;
                {
                    std::unique_lock<std::mutex> lock(mtx);
                    cv.wait(lock, [&]() { return !tasks.empty() || !running; });
                    if (!running && tasks.empty()) return;
                    task = tasks.top();
                    tasks.pop();
                }

                try {
                    std::string body = task.message.GetBody();
                    std::string result = "Processed MessageId: " + task.message.GetMessageId() +
                                         "\nBody: " + body + "\n";

                    // Upload result to S3
                    Aws::S3::Model::PutObjectRequest putRequest;
                    putRequest.SetBucket(bucket);
                    putRequest.SetKey(task.message.GetMessageId() + ".log");

                    auto inputStream = Aws::MakeShared<Aws::StringStream>("");
                    *inputStream << result;
                    inputStream->flush();
                    putRequest.SetBody(inputStream);

                    auto putOutcome = s3.PutObject(putRequest);
                    if (putOutcome.IsSuccess()) {
                        // Delete from SQS only on success
                        Aws::SQS::Model::DeleteMessageRequest delRequest;
                        delRequest.SetQueueUrl(queue_url);
                        delRequest.SetReceiptHandle(task.message.GetReceiptHandle());
                        auto delOutcome = sqs.DeleteMessage(delRequest);
                        if (delOutcome.IsSuccess()) {
                            spdlog::info("Successfully processed and deleted MessageId {}", task.message.GetMessageId());
                        } else {
                            spdlog::error("Failed to delete message: {}", delOutcome.GetError().GetMessage());
                        }
                    } else {
                        spdlog::error("S3 upload failed: {}", putOutcome.GetError().GetMessage());
                        // Do not delete message → will be retried by SQS visibility timeout
                    }
                } catch (const std::exception& ex) {
                    spdlog::error("Exception processing message: {}", ex.what());
                }
            }
        });
    }

    // Poller thread (single long-polling thread is sufficient for high throughput)
    std::thread poller([&]() {
        while (running) {
            Aws::SQS::Model::ReceiveMessageRequest request;
            request.SetQueueUrl(queue_url);
            request.SetMaxNumberOfMessages(10);
            request.SetWaitTimeSeconds(20);
            request.AddMessageAttributeNames("Priority");

            auto outcome = sqs.ReceiveMessage(request);
            if (outcome.IsSuccess()) {
                const auto& messages = outcome.GetResult().GetMessages();
                if (!messages.empty()) {
                    spdlog::info("Received {} messages", messages.size());
                    for (const auto& msg : messages) {
                        int pri = 5;  // default priority
                        const auto& attrs = msg.GetMessageAttributes();
                        if (attrs.find("Priority") != attrs.end()) {
                            pri = std::stoi(attrs.at("Priority").GetStringValue());
                        }
                        Task t{pri, msg};
                        {
                            std::lock_guard<std::mutex> lock(mtx);
                            tasks.push(std::move(t));
                        }
                        cv.notify_all();
                    }
                }
            } else {
                spdlog::error("Receive error: {}", outcome.GetError().GetMessage());
                std::this_thread::sleep_for(std::chrono::seconds(5));
            }
        }
    });

    // Keep running until Ctrl+C
    std::cout << "Processor running. Press Ctrl+C to stop.\n";
    std::cin.get();

    running = false;
    cv.notify_all();
    poller.join();
    for (auto& w : workers) w.join();

    Aws::ShutdownAPI(options);
    return 0;
}
