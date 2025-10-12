#include "queryHelper.h"

static char** dividir_en_tokens(const char* line, int* count_out) {
    char* copia = strdup(line);
    char** tokens = NULL;
    int count = 0;

    char* token = strtok(copia, " ");
    while (token) {
        tokens = realloc(tokens, sizeof(char*) * (count + 1));
        tokens[count++] = strdup(token);
        token = strtok(NULL, " ");
    }

    tokens = realloc(tokens, sizeof(char*) * (count + 1));
    tokens[count] = NULL;  // último = NULL
    *count_out = count;
    free(copia);
    return tokens;
}

static void liberar_tokens(char** tokens) {
    for (int i = 0; tokens[i]; i++)
        free(tokens[i]);
    free(tokens);
}

static void ejecutar_instruccion(uint32_t id, const char* line, t_log* logger) {
    if (!line || strlen(line) == 0) return;

    char* copia = strdup(line);
    char* token = strtok(copia, " ");  // primer palabra = instrucción
    if (!token) {
        free(copia);
        return;
    }

    t_instruccion inst = instruccion_from_string(token);
    log_debug(logger, "Ejecutando instrucción tipo: %s", instruccion_to_string(inst));

    char* arg1 = strtok(NULL, " ");
    char* arg2 = strtok(NULL, " ");
    char* arg3 = strtok(NULL, " ");
    
    switch (inst) {
        case INST_CREATE:
            if (arg1) ejecutar_CREATE(id, arg1);
            break;
        case INST_TRUNCATE:
            if (arg1 && arg2) ejecutar_TRUNCATE(id, arg1, arg2);
            break;
        case INST_WRITE:
            if (arg1 && arg2 && arg3) ejecutar_WRITE(id, arg1, arg2, arg3);
            break;
        case INST_READ:
            if (arg1 && arg2 && arg3) ejecutar_READ(id, arg1, arg2, arg3);
            break;
        case INST_TAG:
            if (arg1 && arg2) ejecutar_TAG(id, arg1, arg2);
            break;
        case INST_COMMIT:
            if (arg1) ejecutar_COMMIT(id, arg1);
            break;
        case INST_FLUSH:
            if (arg1) ejecutar_FLUSH(id, arg1);
            break;

        case INST_DELETE:
            if (arg1) ejecutar_DELETE(id, arg1);
            break;
        case INST_END:
            ejecutar_END(id);
            break;
        default:
            log_warning(logger, "## Query %u: Instrucción desconocida o con argumentos insuficientes: %s", id, line);
            break;
    }

    free(copia);
}

static t_instruccion instruccion_from_string(const char* str) {
    if (strcmp(str, "CREATE") == 0) return INST_CREATE;
    if (strcmp(str, "TRUNCATE") == 0) return INST_TRUNCATE;
    if (strcmp(str, "WRITE") == 0) return INST_WRITE;
    if (strcmp(str, "READ") == 0) return INST_READ;
    if (strcmp(str, "TAG") == 0) return INST_TAG;
    if (strcmp(str, "COMMIT") == 0) return INST_COMMIT;
    if (strcmp(str, "FLUSH") == 0) return INST_FLUSH;
    if (strcmp(str, "DELETE") == 0) return INST_DELETE;
    if (strcmp(str, "END") == 0) return INST_END;
    return INST_INVALID;
}

static const char* instruccion_to_string(t_instruccion inst) {
    switch (inst) {
        case INST_CREATE: return "CREATE";
        case INST_TRUNCATE: return "TRUNCATE";
        case INST_WRITE: return "WRITE";
        case INST_READ: return "READ";
        case INST_TAG: return "TAG";
        case INST_COMMIT: return "COMMIT";
        case INST_FLUSH: return "FLUSH";
        case INST_DELETE: return "DELETE";
        case INST_END: return "END";
        default: return "INVALID";
    }
}

static void ejecutar_CREATE(uint32_t id, char* file_tag) {
    // TODO: en modo real → enviar petición CREATE al Storage
}

static void ejecutar_TRUNCATE(uint32_t id, char* file_tag, char* size) {
    // TODO: convertir size a int si es necesario y enviar a Storage
}

static void ejecutar_WRITE(uint32_t id, char* file_tag, char* direccion, char* contenido) {
    // TODO: escribir en memoria interna o Storage
}

static void ejecutar_READ(uint32_t id, char* file_tag, char* direccion, char* size) {
    // TODO: leer desde memoria interna o Storage
}

static void ejecutar_TAG(uint32_t id, char* origen, char* destino) {
    // TODO: clonar tag en Storage
}

static void ejecutar_COMMIT(uint32_t id, char* file_tag) {
    // TODO: marcar File:Tag como COMMITED
}

static void ejecutar_FLUSH(uint32_t id, char* file_tag) {
    // TODO: persistir los cambios de Memoria Interna a Storage
}

static void ejecutar_DELETE(uint32_t id, char* file_tag) {
    // TODO: eliminar el File:Tag en Storage
}

static void ejecutar_END(uint32_t id) {
    // TODO: notificar al Master fin de Query
}
