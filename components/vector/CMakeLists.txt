project(vector)

set(SOURCE_${PROJECT_NAME}
        vector.cpp
        vector_buffer.cpp
        indexing_vector.cpp
        vector_operations.cpp
        vector_builders.cpp
        storage_parameters.cpp
        data_chunk.cpp
        data_chunk_binary.cpp
        validation.cpp
        operations/apply_operator.cpp
        operations/apply_quantified.cpp

        arrow/appender/bool_data.cpp
        arrow/appender/fixed_size_list_data.cpp
        arrow/appender/struct_data.cpp
        arrow/scaner/arrow_type.cpp
        arrow/scaner/arrow_type_info.cpp
        arrow/scaner/arrow_type_extension.cpp
        arrow/scaner/arrow_conversion.cpp
        arrow/arrow_appender.cpp
        arrow/arrow_converter.cpp
        arrow/arrow_int128.cpp
        arrow/arrow_uuid.cpp
        arrow/schema_metadata.cpp
        arrow/arrow_wrapper.cpp
)
include_directories(${CMAKE_SOURCE_DIR})

add_library(otterbrix_${PROJECT_NAME}
        ${SOURCE_${PROJECT_NAME}}
)

add_library(otterbrix::${PROJECT_NAME} ALIAS otterbrix_${PROJECT_NAME})

set_property(TARGET otterbrix_${PROJECT_NAME} PROPERTY EXPORT_NAME ${PROJECT_NAME})

target_link_libraries(
        otterbrix_${PROJECT_NAME} PUBLIC
        otterbrix::types
        otterbrix::execution_context
        otterbrix::operators
        otterbrix::string_buffer
        otterbrix::regex
        Boost::boost
)

if (DEV_MODE)
    add_subdirectory(tests)
endif ()