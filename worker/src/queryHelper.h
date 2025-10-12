#ifndef QUERY_HELPER_H_
#define QUERY_HELPER_H_

#include <commons/log.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <utils/protocolo.h>

typedef enum {
    INST_CREATE,
    INST_TRUNCATE,
    INST_WRITE,
    INST_READ,
    INST_TAG,
    INST_COMMIT,
    INST_FLUSH,
    INST_DELETE,
    INST_END,
    INST_INVALID
} t_instruccion;


void ejecutar_instruccion(uint32_t id, const char* line, t_log* logger);

#endif /* QUERY_HELPER_H_ */
