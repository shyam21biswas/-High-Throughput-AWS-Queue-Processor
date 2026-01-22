cmake_minimum_required(VERSION 3.15)

# vcpkg toolchain (must be BEFORE project())
set(CMAKE_TOOLCHAIN_FILE "$ENV{HOME}/vcpkg/scripts/buildsystems/vcpkg.cmake" CACHE STRING "")

project(HighThroughputSQSProcessor LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(AWSSDK REQUIRED COMPONENTS sqs s3 transfer)
find_package(spdlog REQUIRED)

add_executable(${PROJECT_NAME} src/main.cpp)

target_link_libraries(${PROJECT_NAME}
    PRIVATE
    aws-cpp-sdk-sqs
    aws-cpp-sdk-s3
    aws-cpp-sdk-transfer
    aws-cpp-sdk-core
    spdlog::spdlog
)
