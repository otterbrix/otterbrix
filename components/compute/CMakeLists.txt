project(compute)

set(${PROJECT_NAME}_SOURCES
        aggregate_state.cpp
        compute_kernel.cpp
        function.cpp
        kernel_executor.cpp
        kernel_signature.cpp
        kernel_utils.cpp

        kernels/aggregate.cpp
        kernels/string_functions.cpp
        kernels/expand_functions.cpp
        kernels/math_functions.cpp
        kernels/datetime_functions.cpp
        kernels/catalog_functions.cpp
        kernels/formatting_functions.cpp
        kernels/array_functions.cpp
        kernels/comparison_functions.cpp
        kernels/enum_functions.cpp
        kernels/uuid_functions.cpp
)

add_library(otterbrix_${PROJECT_NAME}
        ${${PROJECT_NAME}_HEADERS}
        ${${PROJECT_NAME}_SOURCES}
)

add_library(otterbrix::${PROJECT_NAME} ALIAS otterbrix_${PROJECT_NAME})

set_property(TARGET otterbrix_${PROJECT_NAME} PROPERTY EXPORT_NAME ${PROJECT_NAME})

target_link_libraries(
        otterbrix_${PROJECT_NAME} PUBLIC
        otterbrix::vector
        otterbrix::regex
        absl::int128
        otterbrix::date
)

target_include_directories( otterbrix_${PROJECT_NAME} PUBLIC )

if (DEV_MODE)
    add_subdirectory(tests)
endif ()
