#include "queryHelper.h"
#include "memoryHelper.h"
#include "worker.h"

static t_instruccion instruccion_from_string(const char* str);
static const char* instruccion_to_string(t_instruccion inst);
static void ejecutar_CREATE(uint32_t id, char* file_tag);
static void ejecutar_TRUNCATE(uint32_t id, char* file_tag, char* size);
static void ejecutar_WRITE(uint32_t id, char* file_tag, char* direccion, char* contenido);
static void ejecutar_READ(uint32_t id, char* file_tag, char* direccion, char* size);
static void ejecutar_TAG(uint32_t id, char* origen, char* destino);
static void ejecutar_COMMIT(uint32_t id, char* file_tag);
static void ejecutar_FLUSH(uint32_t id, char* file_tag);
static void ejecutar_DELETE(uint32_t id, char* file_tag);
static void ejecutar_END(uint32_t id);
static bool paquete_es_ok(t_paquete* paquete);

void ejecutar_instruccion(uint32_t id, const char* line) {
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
            log_info(logger, "## Query %u: Instrucción desconocida o con argumentos insuficientes: %s", id, line);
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

void enviar_mensaje(op_code codigo, void* buffer, size_t size, int socket) {
    t_paquete* paquete = crear_paquete(codigo);
    agregar_a_paquete(paquete, buffer, size);
    enviar_paquete(paquete, socket);
    eliminar_paquete(paquete);
}

static void ejecutar_CREATE(uint32_t id, char* file_tag) {
    log_info(logger, "## Query %u: Ejecutar CREATE %s", id, file_tag);

    t_paquete* paquete = crear_paquete(OP_CREATE);
    agregar_a_paquete(paquete, file_tag, (int)strlen(file_tag) + 1);
    enviar_paquete(paquete, socket_storage);
    eliminar_paquete(paquete);

    t_paquete* respuesta = recibir_paquete(socket_storage);
    if (paquete_es_ok(respuesta))
        log_info(logger, "CREATE %s exitoso", file_tag);
    else
        log_error(logger, "Fallo CREATE %s", file_tag);

    eliminar_paquete(respuesta);
}

static void ejecutar_TRUNCATE(uint32_t id, char* file_tag, char* size_str) {
    int32_t size = (uint32_t)atoi(size_str);
    log_info(logger, "## Query %u: Ejecutar TRUNCATE %s %u", id, file_tag, size);

    t_paquete* paquete = crear_paquete(OP_TRUNCATE);
    agregar_a_paquete(paquete, file_tag, (int)strlen(file_tag) + 1);
    agregar_a_paquete(paquete, &size, sizeof(uint32_t));
    enviar_paquete(paquete, socket_storage);
    eliminar_paquete(paquete);

    t_paquete* respuesta = recibir_paquete(socket_storage);
    if (paquete_es_ok(respuesta))
        log_info(logger, "TRUNCATE %s exitoso", file_tag);
    else
        log_error(logger, "Fallo TRUNCATE %s", file_tag);

    eliminar_paquete(respuesta);
}

static void ejecutar_WRITE(uint32_t id, char* file_tag, char* direccion_str, char* contenido) {
    uint32_t direccion = (uint32_t)atoi(direccion_str);
    uint32_t nro_pagina = direccion / BLOCK_SIZE_BYTES;
    uint32_t offset = direccion % BLOCK_SIZE_BYTES;

    log_info(logger, "## Query %u: Ejecutar WRITE %s dir=%u (pag=%u, offset=%u) contenido='%s'", id, file_tag, direccion, nro_pagina, offset, contenido);

    t_pagina* pagina = memory_buscar_pagina(file_tag, nro_pagina);
    if (!pagina || !pagina->presente) {
        log_info(logger, "PAGE FAULT en WRITE (%s, pag=%u) -> cargando desde Storage", file_tag, nro_pagina);

        // Pido al Storage el contenido de esa pagina
        t_paquete* paquete = crear_paquete(OP_READ);
        agregar_a_paquete(paquete, file_tag, strlen(file_tag) + 1);
        agregar_a_paquete(paquete, &nro_pagina, sizeof(uint32_t));
        enviar_paquete(paquete, socket_storage);
        eliminar_paquete(paquete);

        t_paquete* resp = recibir_paquete(socket_storage);
        if (!resp) {
            log_error(logger, "No se pudo recibir respuesta del Storage para %s (pag=%u)", file_tag, nro_pagina);
            return;
        }

        if (!paquete_es_ok(resp)){
            log_error(logger, "Fallo WRITE %s (dir=%u) en Storage. No se pudo obtener pagina pagina.", file_tag, direccion);
            eliminar_paquete(resp);
            return;
        }

        log_info(logger, "Página %u de %s cargada desde Storage", nro_pagina, file_tag);

        memory_cargar_pagina(file_tag, nro_pagina, resp->buffer);
        eliminar_paquete(resp);
        pagina = memory_buscar_pagina(file_tag, nro_pagina);
    }

    size_t len = strlen(contenido);
    if (offset + len > BLOCK_SIZE_BYTES) {
        log_info(logger, "WRITE supera el limite de pagina: file=%s pag=%u offset=%u len=%zu -> ajustado a %u", file_tag, nro_pagina, offset, len, BLOCK_SIZE_BYTES - offset);
        len = BLOCK_SIZE_BYTES - offset;
    }

    void* ptr_marco = memory_get_marco_ptr(pagina->marco);
    memcpy(ptr_marco + offset, contenido, len);

    pagina->modificada = true;
    pagina->usada = true;
    pagina->last_used = memory_timestamp();

    log_info(logger, "WRITE %s completado en memoria interna (pag=%u, offset=%u)", file_tag, nro_pagina, offset);
}

static void ejecutar_READ(uint32_t id, char* file_tag, char* direccion_str, char* size_str) {
    uint32_t direccion = (uint32_t)atoi(direccion_str);
    uint32_t size = (uint32_t)atoi(size_str);
    uint32_t nro_pagina = direccion / BLOCK_SIZE_BYTES;
    uint32_t offset = direccion % BLOCK_SIZE_BYTES;

    log_info(logger, "## Query %u: Ejecutar READ %s dir=%u size=%u (pag=%u, offset=%u)", id, file_tag, direccion, size, nro_pagina, offset);

    void* contenido = memory_leer(file_tag, nro_pagina);
    if (!contenido) {
        log_info(logger, "PAGE FAULT en READ (%s, pag=%u) -> cargando desde Storage", file_tag, nro_pagina);

        // pido bloque al Storage
        t_paquete* paquete = crear_paquete(OP_READ);
        agregar_a_paquete(paquete, file_tag, strlen(file_tag) + 1);
        agregar_a_paquete(paquete, &nro_pagina, sizeof(uint32_t));
        enviar_paquete(paquete, socket_storage);
        eliminar_paquete(paquete);

        t_paquete* resp = recibir_paquete(socket_storage);
        if (!resp) {
            log_error(logger, "Fallo READ %s (dir=%u, size=%u)", file_tag, direccion, size);
            return;
        }

        if (!paquete_es_ok(resp)){
            log_error(logger, "Fallo al leer página %u desde Storage para %s", nro_pagina, file_tag);
            eliminar_paquete(resp);
            return;
        }

        memory_cargar_pagina(file_tag, nro_pagina, resp->buffer);
        eliminar_paquete(resp);
        contenido = memory_leer(file_tag, nro_pagina);
    }

    if (offset + size > BLOCK_SIZE_BYTES) {
        log_info(logger, "READ supera el limite de pagina: file=%s pag=%u offset=%u size=%u -> ajustado a %u", file_tag, nro_pagina, offset, size, BLOCK_SIZE_BYTES - offset);
        size = BLOCK_SIZE_BYTES - offset;
    }

    char* ptr_marco = memory_get_marco_ptr(((t_pagina*)memory_buscar_pagina(file_tag, nro_pagina))->marco);
    char* buffer = malloc(size + 1);
    memcpy(buffer, ptr_marco + offset, size);
    buffer[size] = '\0';

    log_info(logger, "READ %s -> '%s' (pag=%u, offset=%u, size=%u)", file_tag, buffer, nro_pagina, offset, size);

    free(buffer);
}

static void ejecutar_TAG(uint32_t id, char* origen, char* destino) {
    log_info(logger, "## Query %u: Ejecutar TAG %s -> %s", id, origen, destino);

    t_paquete* paquete = crear_paquete(OP_TAG);
    agregar_a_paquete(paquete, origen, (int)strlen(origen) + 1);
    agregar_a_paquete(paquete, destino, (int)strlen(destino) + 1);
    enviar_paquete(paquete, socket_storage);
    eliminar_paquete(paquete);

    t_paquete* respuesta = recibir_paquete(socket_storage);
    if (paquete_es_ok(respuesta))
        log_info(logger, "TAG %s -> %s exitoso", origen, destino);
    else
        log_error(logger, "Fallo TAG %s -> %s", origen, destino);

    eliminar_paquete(respuesta);
}

static void ejecutar_COMMIT(uint32_t id, char* file_tag) {
    log_info(logger, "## Query %u: Ejecutar COMMIT %s", id, file_tag);

    t_paquete* paquete = crear_paquete(OP_COMMIT);
    agregar_a_paquete(paquete, file_tag, (int)strlen(file_tag) + 1);
    enviar_paquete(paquete, socket_storage);
    eliminar_paquete(paquete);

    t_paquete* respuesta = recibir_paquete(socket_storage);

    if (paquete_es_ok(respuesta))
        log_info(logger, "COMMIT %s exitoso", file_tag);
    else
        log_error(logger, "Fallo COMMIT %s", file_tag);

    eliminar_paquete(respuesta);
}

static void ejecutar_FLUSH(uint32_t id, char* file_tag) {
     log_info(logger, "## Query %u: Ejecutar FLUSH %s", id, file_tag);

    t_paquete* paquete = crear_paquete(OP_FLUSH);
    agregar_a_paquete(paquete, file_tag, (int)strlen(file_tag) + 1);
    enviar_paquete(paquete, socket_storage);
    eliminar_paquete(paquete);

    t_paquete* respuesta = recibir_paquete(socket_storage);

    if (paquete_es_ok(respuesta))
        log_info(logger, "FLUSH %s exitoso", file_tag);
    else
        log_error(logger, "Fallo FLUSH %s", file_tag);

    eliminar_paquete(respuesta);
}

static void ejecutar_DELETE(uint32_t id, char* file_tag) {
    log_info(logger, "## Query %u: Ejecutar DELETE %s", id, file_tag);

    t_paquete* paquete = crear_paquete(OP_DELETE);
    agregar_a_paquete(paquete, file_tag, (int)strlen(file_tag) + 1);
    enviar_paquete(paquete, socket_storage);
    eliminar_paquete(paquete);

    t_paquete* respuesta = recibir_paquete(socket_storage);

    if (paquete_es_ok(respuesta))
        log_info(logger, "DELETE %s exitoso", file_tag);
    else
        log_error(logger, "Fallo DELETE %s", file_tag);

    eliminar_paquete(respuesta);
}

static void ejecutar_END(uint32_t id) {
    log_info(logger, "## Query %u: Ejecutar END (finalizar query)", id);

    t_paquete* paquete = crear_paquete(OP_END);
    enviar_paquete(paquete, socket_master); // se asume comunicación con Master
    eliminar_paquete(paquete);

    t_paquete* respuesta = recibir_paquete(socket_master);
        
    if (paquete_es_ok(respuesta))
        log_info(logger, "END exitoso - fin de query %u", id);
    else
        log_error(logger, "Fallo END - query %u", id);

    eliminar_paquete(respuesta);
}

static bool paquete_es_ok(t_paquete* paquete) {
    return paquete != NULL && paquete->codigo_operacion == OP_OK;
    // aca se podria agregar logica para verificar si la conexion con storage sigue estando ok, y si no finalizar el worker?
}