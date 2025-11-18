#ifndef QUERY_HELPER_H
#define QUERY_HELPER_H

#include "worker.h"

// Códigos de operación para Storage
#define OP_CREATE   200
#define OP_TRUNCATE 201
#define OP_WRITE    202
#define OP_READ     203
#define OP_TAG      204
#define OP_COMMIT   205
#define OP_FLUSH    206
#define OP_DELETE   207
#define OP_END      208
#define OP_OK       209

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

// Declaraciones de funciones
void ejecutar_instruccion(uint32_t id, const char* line);
void enviar_mensaje_storage(op_code codigo, void* buffer, size_t size, int socket);

#endif