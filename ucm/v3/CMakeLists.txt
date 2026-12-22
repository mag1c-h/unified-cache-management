# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.

add_library(ucm_v3_include INTERFACE)
target_include_directories(ucm_v3_include INTERFACE
    ${CMAKE_CURRENT_SOURCE_DIR}/transfer
    ${CMAKE_CURRENT_SOURCE_DIR}/store
)

add_subdirectory(transfer)
add_subdirectory(store)
if(BUILD_UNIT_TESTS)
    add_subdirectory(test)
endif()
