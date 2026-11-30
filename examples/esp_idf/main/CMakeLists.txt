set(example_embedded_files "")
if(CONFIG_AMQP_EXAMPLE_CUSTOM_CA)
    file(READ "${CMAKE_CURRENT_LIST_DIR}/trusted_ca.pem" example_ca)
    if(NOT example_ca MATCHES "-----BEGIN CERTIFICATE-----")
        message(FATAL_ERROR "Replace main/trusted_ca.pem with your broker's trusted PEM CA certificate before selecting the embedded-CA option")
    endif()
    set(example_embedded_files "trusted_ca.pem")
endif()
idf_component_register(SRCS "main.cpp" INCLUDE_DIRS "."
    PRIV_REQUIRES amqp nvs_flash esp_netif esp_event esp_timer protocol_examples_common
    EMBED_TXTFILES ${example_embedded_files})
target_compile_features(${COMPONENT_LIB} PRIVATE cxx_std_20)
