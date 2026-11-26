find_package(Threads REQUIRED)
# pkg-config selects one archive for all configurations; use the matching vcpkg variant.
find_library(JEMALLOC_LIBRARY_RELEASE NAMES jemalloc
    HINTS "${VCPKG_INSTALLED_DIR}/${VCPKG_TARGET_TRIPLET}/lib" NO_DEFAULT_PATH REQUIRED)
find_library(JEMALLOC_LIBRARY_DEBUG NAMES jemalloc
    HINTS "${VCPKG_INSTALLED_DIR}/${VCPKG_TARGET_TRIPLET}/debug/lib" NO_DEFAULT_PATH)
include(SelectLibraryConfigurations)
select_library_configurations(JEMALLOC)

add_executable(server server.cpp)
target_link_libraries(server PRIVATE nbkv_server CLI11::CLI11 ${JEMALLOC_LIBRARIES}
    Threads::Threads ${CMAKE_DL_LIBS} m)
