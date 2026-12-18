project(sql CXX)

find_package(BISON 3.0 REQUIRED)
find_package(FLEX REQUIRED)

bison_target(
        Parser
        parser/gram.y
        ${CMAKE_CURRENT_BINARY_DIR}/parser/gram.cpp
        DEFINES_FILE ${CMAKE_CURRENT_BINARY_DIR}/parser/gram.hpp
)
add_custom_command(OUTPUT ${BISON_Parser_OUTPUT_SOURCE} APPEND
        COMMAND ${CMAKE_COMMAND} -DHEADER=${BISON_Parser_OUTPUT_HEADER}
                -P ${CMAKE_CURRENT_SOURCE_DIR}/parser/strip_yyparse_prototype.cmake
        DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/parser/strip_yyparse_prototype.cmake)
flex_target(Lexer parser/scan.l ${CMAKE_CURRENT_BINARY_DIR}/parser/scan.cpp)
add_flex_bison_dependency(Lexer Parser)
set_source_files_properties(${BISON_Parser_OUTPUTS} ${FLEX_Lexer_OUTPUTS} PROPERTIES COMPILE_OPTIONS -w)

set(SOURCE_${PROJECT_NAME}
    ${BISON_Parser_OUTPUTS}
    ${FLEX_Lexer_OUTPUTS}

    parser/pg_functions.cpp
    parser/pg_std_list.cpp
    parser/scansup.cpp
    parser/keyword.cpp
    parser/parser.cpp
    parser/extension.cpp
    parser/expr_location.cpp
    parser/guc.cpp

    parser/nodes/value.cpp
    parser/nodes/makefuncs.cpp
    parser/nodes/nodes.cpp
    parser/nodes/parsenodes.h

    transformer/utils.cpp
    transformer/transformer.cpp
    transformer/transform_result.cpp
    transformer/copy_format.cpp

    transformer/impl/transform_database.cpp
    transformer/impl/transform_role.cpp
    transformer/impl/transform_table.cpp
    transformer/impl/transform_select.cpp
    transformer/impl/pull_up_sublinks.cpp
    transformer/impl/transform_table.cpp
    transformer/impl/transform_types.cpp
    transformer/impl/transfrom_common.cpp
    transformer/impl/transform_update.cpp
    transformer/impl/transform_insert.cpp
    transformer/impl/transform_copy.cpp
    transformer/impl/transform_delete.cpp
    transformer/impl/transform_returning.cpp
    transformer/impl/transform_index.cpp
    transformer/impl/transform_alter_table.cpp
    transformer/impl/transform_transaction.cpp
    transformer/impl/transform_checkpoint.cpp
    transformer/impl/transform_cursor.cpp
    transformer/impl/transform_set_setting.cpp
    transformer/impl/transform_prepare.cpp
    transformer/impl/transform_vacuum.cpp
    transformer/impl/transform_sequence.cpp
    transformer/impl/transform_view.cpp
    transformer/impl/transform_matview.cpp
    transformer/impl/transform_macro.cpp
)

include_directories(${CMAKE_SOURCE_DIR})

add_library(otterbrix_${PROJECT_NAME} ${SOURCE_${PROJECT_NAME}})
add_library(otterbrix::${PROJECT_NAME} ALIAS otterbrix_${PROJECT_NAME})

set_property(TARGET otterbrix_${PROJECT_NAME} PROPERTY EXPORT_NAME ${PROJECT_NAME})

target_link_libraries(
    otterbrix_${PROJECT_NAME} PUBLIC
    otterbrix::catalog
    otterbrix::date
    otterbrix::expressions
    otterbrix::logical_plan

    absl::int128
    absl::strings
)

target_include_directories(
    otterbrix_${PROJECT_NAME} PUBLIC
    ${CMAKE_CURRENT_BINARY_DIR}
    ${CMAKE_CURRENT_BINARY_DIR}/parser
)

if (DEV_MODE)
    add_subdirectory(demo_extension)
    add_subdirectory(test)
endif ()
