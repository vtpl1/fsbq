cmake_minimum_required(VERSION 3.15)

set(VERSION 1.0.0)

project(fsbq
  VERSION ${VERSION}
  DESCRIPTION "Fast Shared-Buffer Queue: IPC ring buffer with overflow spill"
)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

add_subdirectory(writer)
add_subdirectory(reader)
