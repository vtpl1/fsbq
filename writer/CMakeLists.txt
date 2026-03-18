find_package(Boost REQUIRED)
find_package(spdlog REQUIRED)

add_executable(writer src/writer.cpp)

target_include_directories(writer PRIVATE ${CMAKE_SOURCE_DIR}/include)

target_link_libraries(writer
    PRIVATE Boost::boost
    PRIVATE spdlog::spdlog
)

target_compile_definitions(writer PRIVATE
    NOMINMAX WIN32_LEAN_AND_MEAN _CRT_SECURE_NO_WARNINGS
)

target_compile_options(writer PRIVATE
    $<$<CXX_COMPILER_ID:MSVC>:/utf-8 /W3>
)
