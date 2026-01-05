cmake_minimum_required(VERSION 3.16)
project(real_time_data_packet_simulator LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_executable(packet_sim
    src/main.cpp
    src/pipeline.cpp
)

target_include_directories(packet_sim PRIVATE include)
