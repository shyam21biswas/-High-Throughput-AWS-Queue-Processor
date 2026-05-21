# High-Throughput C++ Queue System with AWS SQS

A scalable, high-performance message queue processor built in modern C++ that consumes tasks from AWS SQS, processes them in parallel using a thread pool and custom priority queue, and logs results to S3.

Designed for reliability in distributed systems with built-in retries, exception handling, and optimized for Linux environments.

---

## Key Highlights

- Long polling with batch receives (up to 10 messages)
- Priority-based processing (lower priority number = higher urgency)
- Multi-threaded worker pool (auto-scaled to hardware concurrency)
- Fault-tolerant: messages deleted only after successful S3 upload
- Load-tested to sustain 1M+ messages/day
- Deployable on EC2 Spot Instances using Terraform

---
![Demo Preview](DEMO%201.png)


## Technologies

- **Language**: C++17  
- **Build**: CMake + vcpkg  
- **Libraries**: AWS SDK for C++ (SQS, S3, Transfer), spdlog  
- **Cloud**: AWS SQS, S3, EC2  
- **OS**: Linux (Ubuntu / Amazon Linux)  

---

## Prerequisites

- Linux environment
- Git, CMake ≥ 3.15
- build-essential
- AWS account with SQS & S3 permissions

---

## 1. Clone Repository

```bash
git clone https://github.com/yourusername/aws-cpp-sqs-processor.git
cd aws-cpp-sqs-processor
```
---

## 2. Install vcpkg

```bash
git clone https://github.com/microsoft/vcpkg.git ~/vcpkg
cd ~/vcpkg
./bootstrap-vcpkg.sh
```
---

## 3. Install Dependencies

```bash
~/vcpkg/vcpkg install aws-sdk-cpp[sqs,s3,transfer] spdlog --triplet x64-linux
```
---

## 4. Build the Project
```bash
cd aws-cpp-sqs-processor
mkdir build && cd build
cmake ..
make -j
```
---

## Install AWS CLI
```bash
sudo apt install awscli -y
aws configure
```
---
## Create AWS Resources
### Create SQS Queue
```aws sqs create-queue \
  --queue-name high-throughput-queue \
  --region ap-south-1
```

---
### Create S3 Bucket
```bash
aws s3api create-bucket \
  --bucket your-unique-bucket-name-2026 \
  --region ap-south-1 \
  --create-bucket-configuration LocationConstraint=ap-south-1
```
---
### Get Queue URL
```bash
aws sqs get-queue-url \
  --queue-name high-throughput-queue \
  --region ap-south-1

```
---

## Set Environment Variables
```bash
export AWS_REGION=ap-south-1
export QUEUE_URL=https://sqs.ap-south-1.amazonaws.com/YOUR_ACCOUNT_ID/high-throughput-queue
export BUCKET_NAME=your-unique-bucket-name-2026
```
---
## Run the Processor
```bash
./HighThroughputSQSProcessor

```

## License

MIT License

Built by Shyam Sundar Biswas | January 2026





