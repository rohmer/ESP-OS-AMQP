cmake_minimum_required(VERSION 3.22)
set(EXTRA_COMPONENT_DIRS
    "${CMAKE_CURRENT_LIST_DIR}/../../../components/amqp"
    "${CMAKE_CURRENT_LIST_DIR}/../../../components/grasp"
    "$ENV{IDF_PATH}/examples/common_components/protocol_examples_common")
set(COMPONENTS main)
include($ENV{IDF_PATH}/tools/cmake/project.cmake)
project(amqp_tls_example)
