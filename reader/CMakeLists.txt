find_package(Boost REQUIRED)
find_package(spdlog REQUIRED)

add_executable(reader src/reader.cpp)

target_include_directories(reader PRIVATE ${CMAKE_SOURCE_DIR}/include)

target_link_libraries(reader
    PRIVATE Boost::boost
    PRIVATE spdlog::spdlog
)

target_compile_definitions(reader PRIVATE
    NOMINMAX WIN32_LEAN_AND_MEAN _CRT_SECURE_NO_WARNINGS
)

target_compile_options(reader PRIVATE
    $<$<CXX_COMPILER_ID:MSVC>:/utf-8 /W3>
)
