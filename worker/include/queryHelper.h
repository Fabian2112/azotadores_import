#ifndef QUERY_HELPER_H
#define QUERY_HELPER_H

#include "worker.h"


// Tipos de instrucciones (renombrado para evitar conflicto)
typedef enum {
    QUERY_INST_INVALID = -1,
    QUERY_INST_CREATE,
    QUERY_INST_TRUNCATE,
    QUERY_INST_WRITE,
    QUERY_INST_READ,
    QUERY_INST_TAG,
    QUERY_INST_COMMIT,
    QUERY_INST_FLUSH,
    QUERY_INST_DELETE,
    QUERY_INST_END
} t_query_instruccion;

typedef enum {
    ERROR_CRITICO,      // Detiene la query
    ERROR_NO_CRITICO    // Continúa la ejecución
} t_tipo_error;

// Declaraciones de funciones
bool ejecutar_instruccion(uint32_t id, const char* line, uint32_t pc);
t_query_instruccion instruccion_from_string(const char* str);
void enviar_mensaje_storage(op_code codigo, void* buffer, size_t size, int socket);
bool ejecutar_END(uint32_t id);
bool recibir_respuesta_storage_simple_interruptible(t_log* logger, int socket);
bool ejecutar_TAG_mejorado(uint32_t id, char* origen, char* destino);
bool ejecutar_TRUNCATE(uint32_t id, char* file_tag, char* size_str);
bool ejecutar_TRUNCATE_mejorado(uint32_t id, char* file_tag, char* size_str);
bool ejecutar_WRITE_mejorado(uint32_t id, char* file_tag, char* direccion_str, char* contenido);
bool ejecutar_FLUSH_mejorado(uint32_t id, char* file_tag);
extern t_buffer* recibir_pagina_storage(t_log* logger, int socket);
extern bool recibir_respuesta_storage_simple(t_log* logger, int socket);
bool enviar_string_storage_interruptible(const char* str, int socket);
t_buffer* storage_solicitar_pagina_interruptible(const char* file_tag, uint32_t nro_pagina);
extern uint32_t current_query_id;
#endif
