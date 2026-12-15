cmake_minimum_required(VERSION 3.20)
project(io_pattern_core_tests LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
find_package(Threads REQUIRED)
set(STORE "${CMAKE_CURRENT_SOURCE_DIR}/../..")
set(SOURCES
    async_access_recorder
    collector_impl
    reporter
    feedback
    degrading_policy_engine
    legacy_eviction_ops
    kmeans_analyzer
    observability
    sliding_window_analyzer
    tier_executor
    resilient_analyzer
    runtime
    threshold_analyzer)
foreach(NAME IN LISTS SOURCES)
  list(APPEND CORE_SOURCES "${STORE}/src/io_pattern/${NAME}.cpp")
endforeach()
set(IO_PATTERN_SCORER_SOURCE
    "${STORE}/src/io_pattern/policy_strategies.cpp"
    CACHE FILEPATH
          "Scoring source; override only for old/new algorithm comparison")
list(APPEND CORE_SOURCES "${IO_PATTERN_SCORER_SOURCE}")
add_executable(io_pattern_core_test io_pattern_core_test.cpp ${CORE_SOURCES})
target_include_directories(
  io_pattern_core_test PRIVATE "${STORE}/include" "${CMAKE_CURRENT_SOURCE_DIR}"
                               "${STORE}/../mooncake-integration/store")
target_link_libraries(io_pattern_core_test PRIVATE Threads::Threads)
enable_testing()
add_test(NAME io_pattern_core_test COMMAND io_pattern_core_test)

add_executable(recorder_bench recorder_bench.cpp
                              ${STORE}/src/io_pattern/async_access_recorder.cpp)
target_include_directories(recorder_bench PRIVATE "${STORE}/include")
target_link_libraries(recorder_bench PRIVATE Threads::Threads)
