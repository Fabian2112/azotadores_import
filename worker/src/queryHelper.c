#include "queryHelper.h"
#include "memoryHelper.h"

static t_query_instruccion instruccion_from_string(const char* str);
static const char* instruccion_to_string(t_query_instruccion inst);
static void ejecutar_CREATE(uint32_t id, char* file_tag);
static void ejecutar_TRUNCATE(uint32_t id, char* file_tag, char* size);
static void ejecutar_WRITE(uint32_t id, char* file_tag, char* direccion, char* contenido);
static void ejecutar_READ(uint32_t id, char* file_tag, char* direccion, char* size);
static void ejecutar_TAG(uint32_t id, char* origen, char* destino);
static void ejecutar_COMMIT(uint32_t id, char* file_tag);
static void ejecutar_FLUSH(uint32_t id, char* file_tag);
static void ejecutar_DELETE(uint32_t id, char* file_tag);
static void ejecutar_END(uint32_t id);
static uint32_t current_pc = 0;

extern bool recibir_respuesta_storage_simple(t_log* logger, int socket);
extern t_buffer* recibir_pagina_storage(t_log* logger, int socket);


// FUNCIONES AUXILIARES

// Función auxiliar para enviar PC al Storage
static void enviar_pc_a_storage(uint32_t pc, int socket) {
    // Enviar código especial para PC primero
    int cod_op_pc = htonl(OP_PROGRAM_COUNTER); // Definir OP_PROGRAM_COUNTER = 300 o similar
    send(socket, &cod_op_pc, sizeof(int), MSG_NOSIGNAL);
    
    // Luego enviar el valor del PC
    uint32_t pc_network = htonl(pc);
    send(socket, &pc_network, sizeof(uint32_t), MSG_NOSIGNAL);
    log_debug(logger, "PC enviado al Storage: %u", pc);
}

// Función auxiliar para parsear file:tag y separar en filename y tag
static void parse_file_tag(const char* file_tag_str, char** filename, char** tag) {
    if (!file_tag_str) {
        *filename = strdup("unknown");
        *tag = strdup("BASE");
        return;
    }
    
    char* copia = strdup(file_tag_str);
    char* separador = strchr(copia, ':');
    
    if (separador) {
        *separador = '\0';
        *filename = strdup(copia);
        *tag = strdup(separador + 1);
        
        // Validar que el tag no esté vacío
        if (strlen(*tag) == 0) {
            free(*tag);
            *tag = strdup("BASE");
        }
    } else {
        // Si no hay ':', usar el string completo como filename y tag por defecto
        *filename = strdup(copia);
        *tag = strdup("BASE");
    }
    
    free(copia);
    
    log_debug(logger, "Parseado file:tag: '%s' -> filename='%s', tag='%s'", 
              file_tag_str, *filename, *tag);
}

// Función auxiliar para enviar string al storage
static void enviar_string_storage(const char* str, int socket) {
    uint32_t tam_str = htonl((uint32_t)(strlen(str) + 1));
    send(socket, &tam_str, sizeof(uint32_t), MSG_NOSIGNAL);
    send(socket, str, strlen(str) + 1, MSG_NOSIGNAL);
}

void enviar_mensaje_storage(op_code codigo, void* buffer, size_t size, int socket) {
    t_paquete* paquete = crear_paquete(codigo, logger);
    agregar_a_paquete(paquete, buffer, size);
    enviar_paquete(paquete, socket);
    eliminar_paquete(paquete);
}

// Función auxiliar para enviar resultado READ al Master
void enviar_resultado_read_a_master(uint32_t query_id, const char* datos, uint32_t size) {
    log_info(logger, "Enviando resultado READ al Master - Query %u | Tamaño: %u bytes", 
             query_id, size);

    if (socket_master == -1) {
        log_error(logger, "No hay conexión con el Master");
        return;
    }

    // Validar parámetros
    if (datos == NULL || size == 0) {
        log_error(logger, "Datos inválidos para enviar READ");
        return;
    }
    
    // Crear paquete con RESULTADO_READ
    t_paquete* paquete = crear_paquete(RESULTADO_READ, logger);
    
    if (paquete == NULL) {
        log_error(logger, "Error al crear paquete para resultado READ");
        return;
    }
    
    // Agregar query_id (4 bytes)
    agregar_a_paquete(paquete, &query_id, sizeof(uint32_t));
    log_debug(logger, "Query ID agregado: %u", query_id);
    
    // Agregar tamaño (4 bytes)
    agregar_a_paquete(paquete, &size, sizeof(uint32_t));
    log_debug(logger, "Tamaño agregado: %u", size);
    
    // Agregar datos (size bytes)
    agregar_a_paquete(paquete, (void*)datos, size);
    log_debug(logger, "Datos agregados: %u bytes", size);
    
    // LOG DETALLADO DEL PAQUETE ANTES DE ENVIAR
    log_info(logger, "Paquete READ preparado: cod_op=%d, buffer_size=%u, query_id=%u, data_size=%u", 
             RESULTADO_READ, paquete->buffer->size, query_id, size);
    
    // Enviar paquete al Master
    enviar_paquete(paquete, socket_master);
    
    log_info(logger, "Resultado READ enviado al Master - Query %u | Tamaño: %u bytes", 
             query_id, size);
    
    eliminar_paquete(paquete);
}


// FUNCIONES DE EJECUCION

void ejecutar_instruccion(uint32_t id, const char* line, uint32_t pc) {
    log_info(logger, "## Query %u: Ejecutando instrucción: %s", id, line);
    
    // Guardar PC actual en variable global
    current_pc = pc;

    if (!line || strlen(line) == 0) return;

    char* copia = strdup(line);
    char* token = strtok(copia, " ");
    if (!token) {
        free(copia);
        return;
    }

    t_query_instruccion inst = instruccion_from_string(token);
    log_debug(logger, "Ejecutando instrucción tipo: %s", instruccion_to_string(inst));

    char* arg1 = strtok(NULL, " ");
    char* arg2 = strtok(NULL, " ");
    char* arg3 = strtok(NULL, " ");
    
    switch (inst) {
        case QUERY_INST_CREATE:
            if (arg1) ejecutar_CREATE(id, arg1);
            break;
        case QUERY_INST_TRUNCATE:
            if (arg1 && arg2) ejecutar_TRUNCATE(id, arg1, arg2);
            break;
        case QUERY_INST_WRITE:
            if (arg1 && arg2 && arg3) ejecutar_WRITE(id, arg1, arg2, arg3);
            break;
        case QUERY_INST_READ:
            if (arg1 && arg2 && arg3) ejecutar_READ(id, arg1, arg2, arg3);
            break;
        case QUERY_INST_TAG:
            if (arg1 && arg2) ejecutar_TAG(id, arg1, arg2);
            break;
        case QUERY_INST_COMMIT:
            if (arg1) ejecutar_COMMIT(id, arg1);
            break;
        case QUERY_INST_FLUSH:
            if (arg1) ejecutar_FLUSH(id, arg1);
            break;
        case QUERY_INST_DELETE:
            if (arg1) ejecutar_DELETE(id, arg1);
            break;
        case QUERY_INST_END:
            ejecutar_END(id);
            break;
        default:
            log_info(logger, "## Query %u: Instrucción desconocida: %s", id, line);
            break;
    }

    free(copia);
}

static t_query_instruccion instruccion_from_string(const char* str) {
    if (strcmp(str, "CREATE") == 0) return QUERY_INST_CREATE;
    if (strcmp(str, "TRUNCATE") == 0) return QUERY_INST_TRUNCATE;
    if (strcmp(str, "WRITE") == 0) return QUERY_INST_WRITE;
    if (strcmp(str, "READ") == 0) return QUERY_INST_READ;
    if (strcmp(str, "TAG") == 0) return QUERY_INST_TAG;
    if (strcmp(str, "COMMIT") == 0) return QUERY_INST_COMMIT;
    if (strcmp(str, "FLUSH") == 0) return QUERY_INST_FLUSH;
    if (strcmp(str, "DELETE") == 0) return QUERY_INST_DELETE;
    if (strcmp(str, "END") == 0) return QUERY_INST_END;
    return QUERY_INST_INVALID;
}

static const char* instruccion_to_string(t_query_instruccion inst) {
    switch (inst) {
        case QUERY_INST_CREATE: return "CREATE";
        case QUERY_INST_TRUNCATE: return "TRUNCATE";
        case QUERY_INST_WRITE: return "WRITE";
        case QUERY_INST_READ: return "READ";
        case QUERY_INST_TAG: return "TAG";
        case QUERY_INST_COMMIT: return "COMMIT";
        case QUERY_INST_FLUSH: return "FLUSH";
        case QUERY_INST_DELETE: return "DELETE";
        case QUERY_INST_END: return "END";
        default: return "INVALID";
    }
}


// IMPLEMENTACION DE OPERACIONES

static void ejecutar_CREATE(uint32_t id, char* file_tag) {
    log_info(logger, "## Query %u: Ejecutar CREATE %s", id, file_tag);

    // Parsear file_tag en filename y tag
    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "CREATE parseado: filename='%s', tag='%s'", filename, tag);

    // ENVIAR PC ANTES DE LA OPERACIÓN
    enviar_pc_a_storage(current_pc, socket_storage);

    // Mostrar el valor de OP_CREATE que se enviará
    log_info(logger, "Enviando OP_CREATE (valor: %d) al Storage", OP_CREATE);
    
    // Enviar código de operación
    int cod_op = htonl(OP_CREATE);
    send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL);

    log_info(logger, "Enviando CREATE para %s:%s al Storage", filename, tag);
    
    // Enviar filename
    enviar_string_storage(filename, socket_storage);
    
    // Enviar tag
    enviar_string_storage(tag, socket_storage);

    // Esperar un momento para que el Storage procese
    usleep(100000); // 100ms
    
    bool resultado = recibir_respuesta_storage_simple(logger, socket_storage);
    
    if (resultado) {
        log_info(logger, "CREATE %s:%s exitoso", filename, tag);
    } else {
        log_error(logger, "Fallo CREATE %s:%s", filename, tag);
    }
    
    free(filename);
    free(tag);
}

static void ejecutar_TRUNCATE(uint32_t id, char* file_tag, char* size_str) {
    int32_t size = (uint32_t)atoi(size_str);
    log_info(logger, "## Query %u: Ejecutar TRUNCATE %s %u", id, file_tag, size);

    // Parsear file_tag en filename y tag
    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "TRUNCATE parseado: filename='%s', tag='%s', size=%u", filename, tag, size);

    // ENVIAR PC
    enviar_pc_a_storage(current_pc, socket_storage);

    // VERIFICAR que el socket esté listo
    if (socket_storage < 0) {
        log_error(logger, "Socket de storage inválido");
        free(filename);
        free(tag);
        return;
    }

    log_info(logger, "DEBUG: OP_TRUNCATE tiene valor: %d", OP_TRUNCATE);

    // Enviar código de operación
    int cod_op = htonl(OP_TRUNCATE);
     log_info(logger, "DEBUG: Enviando código: %d (network: %d)", OP_TRUNCATE, cod_op);
    send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL);

    log_info(logger, "Enviando TRUNCATE para %s:%s al Storage", filename, tag);
    
    // Enviar filename
    enviar_string_storage(filename, socket_storage);
    
    // Enviar tag
    enviar_string_storage(tag, socket_storage);
    
    // Enviar nuevo tamaño
    uint32_t size_network = htonl(size);
    if (send(socket_storage, &size_network, sizeof(uint32_t), MSG_NOSIGNAL) != sizeof(uint32_t)) {
        log_error(logger, "Error enviando tamaño en TRUNCATE");
        free(filename);
        free(tag);
        return;
    }
    
    bool resultado = recibir_respuesta_storage_simple(logger, socket_storage);
    
    if (resultado) {
        log_info(logger, "TRUNCATE %s:%s exitoso", filename, tag);
    } else {
        log_error(logger, "Fallo TRUNCATE %s:%s", filename, tag);
    }
    
    free(filename);
    free(tag);

    //Pequeña pausa para asegurar procesamiento completo
    usleep(50000); // 50ms adicionales
}

static void ejecutar_WRITE(uint32_t id, char* file_tag, char* direccion_str, char* contenido) {
    uint32_t direccion = (uint32_t)atoi(direccion_str);
    uint32_t nro_pagina = direccion / BLOCK_SIZE_BYTES;
    uint32_t offset = direccion % BLOCK_SIZE_BYTES;

    log_info(logger, "## Query %u: Ejecutar WRITE %s dir=%u (pag=%u, offset=%u) contenido='%s'", id, file_tag, direccion, nro_pagina, offset, contenido);

    // Primero escribir en memoria interna
    t_pagina* pagina = memory_buscar_pagina(file_tag, nro_pagina);
    if (!pagina || !pagina->presente) {
        log_info(logger, "PAGE FAULT en WRITE (%s, pag=%u) -> cargando desde Storage", file_tag, nro_pagina);

        // Enviar código de operación READ
        int cod_op = htonl(OP_READ);
        send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL);
        
        // Enviar file_tag como string
        uint32_t tam_str = htonl((uint32_t)(strlen(file_tag) + 1));
        send(socket_storage, &tam_str, sizeof(uint32_t), MSG_NOSIGNAL);
        send(socket_storage, file_tag, strlen(file_tag) + 1, MSG_NOSIGNAL);
        
        // Enviar número de página
        uint32_t pagina_network = htonl(nro_pagina);
        send(socket_storage, &pagina_network, sizeof(uint32_t), MSG_NOSIGNAL);

        //función para recibir página
        t_buffer* resp_buffer = recibir_pagina_storage(logger, socket_storage);
        if (!resp_buffer) {
            log_error(logger, "No se pudo recibir página del Storage para %s (pag=%u)", file_tag, nro_pagina);
            return;
        }

        log_info(logger, "Página %u de %s cargada desde Storage", nro_pagina, file_tag);

        // Cargar página en memoria
        memory_cargar_pagina(file_tag, nro_pagina, resp_buffer);
        
        // Liberar el buffer
        if (resp_buffer->stream) free(resp_buffer->stream);
        free(resp_buffer);
        
        // Actualizar puntero de página
        pagina = memory_buscar_pagina(file_tag, nro_pagina);
    }

    // Ahora realizar el WRITE en la página cargada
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

    // Escribir también en el Storage usando el nuevo formato
    log_info(logger, "Enviando WRITE al Storage para persistencia...");

    // Parsear file_tag en filename y tag (nuevo formato)
    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "WRITE Storage parseado: filename='%s', tag='%s', pagina=%u", filename, tag, nro_pagina);

    // ENVIAR PC
    enviar_pc_a_storage(current_pc, socket_storage);

    // Enviar código de operación WRITE al Storage
    int cod_op_write = htonl(OP_WRITE);
    send(socket_storage, &cod_op_write, sizeof(int), MSG_NOSIGNAL);

    log_info(logger, "Enviando WRITE para %s:%s al Storage", filename, tag);
    
    // Enviar filename
    enviar_string_storage(filename, socket_storage);
    
    // Enviar tag
    enviar_string_storage(tag, socket_storage);
    
    // Enviar número de página
    uint32_t pagina_network = htonl(nro_pagina);
    send(socket_storage, &pagina_network, sizeof(uint32_t), MSG_NOSIGNAL);
    
    // Enviar datos completos de la página (no solo el contenido modificado)
    size_t block_size = BLOCK_SIZE_BYTES;
    void* data = malloc(block_size);
    if (!data) {
        log_error(logger, "Error al allocar datos para WRITE Storage");
        free(filename);
        free(tag);
        return;
    }
    
    // Copiar todo el contenido de la página (marco completo)
    memcpy(data, ptr_marco, block_size);

    // Enviar tamaño de datos
    uint32_t data_size_network = htonl((uint32_t)block_size);
    send(socket_storage, &data_size_network, sizeof(uint32_t), MSG_NOSIGNAL);
    
    // Enviar datos
    if (send(socket_storage, data, block_size, MSG_NOSIGNAL) != (ssize_t)block_size) {
        log_error(logger, "Error enviando datos en WRITE Storage");
    } else {
        log_info(logger, "Datos enviados al Storage: %zu bytes", block_size);
    }
    
    free(data);

    // Esperar respuesta del Storage
    bool resultado = recibir_respuesta_storage_simple(logger, socket_storage);
    
    if (resultado) {
        log_info(logger, "WRITE Storage %s:%s exitoso", filename, tag);
    } else {
        log_error(logger, "Fallo WRITE Storage %s:%s", filename, tag);
    }
    
    free(filename);
    free(tag);
}

static void ejecutar_FLUSH(uint32_t id, char* file_tag) {
    log_info(logger, "## Query %u: Ejecutar FLUSH %s", id, file_tag);

    // Parsear file_tag en filename y tag
    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "FLUSH parseado: filename='%s', tag='%s'", filename, tag);

    // ENVIAR PC
    enviar_pc_a_storage(current_pc, socket_storage);

    // Enviar código de operación
    int cod_op = htonl(OP_FLUSH);
    send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL);

    log_info(logger, "Enviando FLUSH para %s:%s al Storage", filename, tag);
    
    // Enviar filename
    enviar_string_storage(filename, socket_storage);
    
    // Enviar tag
    enviar_string_storage(tag, socket_storage);

    // Esperar un momento para que el Storage procese
    usleep(100000); // 100ms
    
    bool resultado = recibir_respuesta_storage_simple(logger, socket_storage);
    
    if (resultado) {
        log_info(logger, "FLUSH %s:%s exitoso", filename, tag);
    } else {
        log_error(logger, "Fallo FLUSH %s:%s", filename, tag);
    }
    
    free(filename);
    free(tag);
}

static void ejecutar_COMMIT(uint32_t id, char* file_tag) {
    log_info(logger, "## Query %u: Ejecutar COMMIT %s", id, file_tag);

    // Parsear file_tag en filename y tag
    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "COMMIT parseado: filename='%s', tag='%s'", filename, tag);

    // ENVIAR PC
    enviar_pc_a_storage(current_pc, socket_storage);

    // Enviar código de operación
    int cod_op = htonl(OP_COMMIT);
    send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL);

    log_info(logger, "Enviando COMMIT para %s:%s al Storage", filename, tag);
    
    // Enviar filename
    enviar_string_storage(filename, socket_storage);
    
    // Enviar tag
    enviar_string_storage(tag, socket_storage);

    // Esperar un momento para que el Storage procese
    usleep(100000); // 100ms
    
    bool resultado = recibir_respuesta_storage_simple(logger, socket_storage);
    
    if (resultado) {
        log_info(logger, "COMMIT %s:%s exitoso", filename, tag);
    } else {
        log_error(logger, "Fallo COMMIT %s:%s", filename, tag);
    }
    
    free(filename);
    free(tag);
}

static void ejecutar_READ(uint32_t id, char* file_tag, char* direccion_str, char* size_str) {
    uint32_t direccion = (uint32_t)atoi(direccion_str);
    uint32_t size = (uint32_t)atoi(size_str);
    uint32_t nro_pagina = direccion / BLOCK_SIZE_BYTES;
    uint32_t offset = direccion % BLOCK_SIZE_BYTES;

    log_info(logger, "## Query %u: Ejecutar READ %s dir=%u size=%u (pag=%u, offset=%u)", 
             id, file_tag, direccion, size, nro_pagina, offset);

    // 1. INTENTAR LEER DE MEMORIA LOCAL PRIMERO (caché)
    void* contenido = memory_leer(file_tag, nro_pagina);
    
    if (!contenido) {
        log_info(logger, "PAGE FAULT en READ (%s, pag=%u) -> cargando desde Storage", file_tag, nro_pagina);

        // ===== COMUNICACIÓN CON STORAGE =====

        // IMPORTANTE: Storage espera file_tag completo (MATERIAS:BASE), NO separado
        log_info(logger, "Enviando READ al Storage para %s página %u", file_tag, nro_pagina);

        // ENVIAR PC
        enviar_pc_a_storage(current_pc, socket_storage);

        // 1. Enviar código de operación READ
        int cod_op = OP_READ;
        int cod_op_network = htonl(cod_op);
        ssize_t bytes_sent = send(socket_storage, &cod_op_network, sizeof(int), MSG_NOSIGNAL);
        
        if (bytes_sent <= 0) {
            log_error(logger, "Error al enviar OP_READ al Storage: %s", strerror(errno));
            return;
        }
        
        log_info(logger, "OP_READ enviado al Storage (código: %d)", cod_op);
        
        // 2. Enviar file_tag COMPLETO (filename:tag) en UN SOLO STRING
        // Storage lo parsea internamente
        uint32_t tam_file_tag = strlen(file_tag);
        uint32_t tam_file_tag_network = htonl(tam_file_tag);
        
        bytes_sent = send(socket_storage, &tam_file_tag_network, sizeof(uint32_t), MSG_NOSIGNAL);
        if (bytes_sent <= 0) {
            log_error(logger, "Error al enviar tamaño de file_tag: %s", strerror(errno));
            return;
        }
        
        bytes_sent = send(socket_storage, file_tag, tam_file_tag, MSG_NOSIGNAL);
        if (bytes_sent <= 0) {
            log_error(logger, "Error al enviar file_tag: %s", strerror(errno));
            return;
        }
        
        log_info(logger, "file_tag enviado al Storage: '%s' (%u bytes)", file_tag, tam_file_tag);
        
        // 3. Enviar número de página
        uint32_t pagina_network = htonl(nro_pagina);
        bytes_sent = send(socket_storage, &pagina_network, sizeof(uint32_t), MSG_NOSIGNAL);
        
        if (bytes_sent <= 0) {
            log_error(logger, "Error al enviar página: %s", strerror(errno));
            return;
        }
        
        log_info(logger, "Página enviada al Storage: %u", nro_pagina);

        // ===== ESPERAR RESPUESTA DEL STORAGE =====
        
        log_info(logger, "Esperando respuesta del Storage...");

        // Esperar respuesta usando la función existente
        t_buffer* resp_buffer = recibir_pagina_storage(logger, socket_storage);
    
        if (!resp_buffer) {
            log_error(logger, "ERROR: NO SE RECIBIÓ RESPUESTA STORAGE");
            enviar_error_a_master(id, "Error al leer del Storage");
            return;
        }

        log_info(logger, "Página %u de %s recibida desde Storage (%u bytes)", 
                 nro_pagina, file_tag, resp_buffer->size);

        // Cargar página en memoria interna
        memory_cargar_pagina(file_tag, nro_pagina, resp_buffer);
        
        log_info(logger, "Página %u de %s cargada en memoria local", nro_pagina, file_tag);
        
        // Liberar el buffer
        if (resp_buffer->stream) free(resp_buffer->stream);
        free(resp_buffer);
        
        // Volver a leer de memoria ahora que está cargada
        contenido = memory_leer(file_tag, nro_pagina);
        
        if (!contenido) {
            log_error(logger, "Error: Página cargada pero no se pudo leer de memoria");
            return;
        }
    } else {
        log_info(logger, "READ %s página %u encontrada en MEMORIA (cache hit)", 
                 file_tag, nro_pagina);
    }

    // Verificar que el READ no supere el límite de la página
    if (offset + size > BLOCK_SIZE_BYTES) {
        log_warning(logger, "READ supera límite de página: file=%s pag=%u offset=%u size=%u -> ajustado a %u", 
                    file_tag, nro_pagina, offset, size, BLOCK_SIZE_BYTES - offset);
        size = BLOCK_SIZE_BYTES - offset;
    }

    // Obtener puntero al marco de memoria
    t_pagina* pagina = memory_buscar_pagina(file_tag, nro_pagina);
    if (!pagina) {
        log_error(logger, "Error: No se encontró página en memoria");
        enviar_error_a_master(id, "Página no encontrada en memoria");
        return;
    }

    char* ptr_marco = memory_get_marco_ptr(pagina->marco);

    if (!ptr_marco) {
        log_error(logger, "Error: No se pudo obtener puntero al marco de memoria");
        enviar_error_a_master(id, "Error de acceso a memoria");
        return;
    }


    // Extraer datos solicitados
    char* buffer = malloc(size + 1);
    memcpy(buffer, ptr_marco + offset, size);
    buffer[size] = '\0';

    log_info(logger, "READ %s -> '%s' (pag=%u, offset=%u, size=%u)", 
             file_tag, buffer, nro_pagina, offset, size);

    // ENVIAR RESULTADO AL MASTER
    enviar_resultado_read_a_master(id, buffer, size);

    free(buffer);
}

static void ejecutar_TAG(uint32_t id, char* origen, char* destino) {
    log_info(logger, "## Query %u: Ejecutar TAG %s -> %s", id, origen, destino);

    // VERIFICAR FORMATO ANTES DE ENVIAR
    if (!origen || !destino || strlen(origen) == 0 || strlen(destino) == 0) {
        log_error(logger, "TAG: Parámetros inválidos origen='%s' destino='%s'", origen, destino);
        return;
    }

    // ENVIAR PC
    enviar_pc_a_storage(current_pc, socket_storage);

    // Enviar código de operación
    int cod_op = htonl(OP_TAG);
    if (send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "TAG: Error al enviar código de operación");
        return;
    }
    

// ENVIAR ORIGEN CON VERIFICACIÓN
    log_info(logger, "TAG: Enviando origen: '%s'", origen);
    uint32_t tam_origen = strlen(origen);
    uint32_t tam_origen_network = htonl(tam_origen);
    
    if (send(socket_storage, &tam_origen_network, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "TAG: Error al enviar tamaño de origen");
        return;
    }
    
    if (send(socket_storage, origen, tam_origen, MSG_NOSIGNAL) <= 0) {
        log_error(logger, "TAG: Error al enviar contenido de origen");
        return;
    }
    
    // ENVIAR DESTINO CON VERIFICACIÓN
    log_info(logger, "TAG: Enviando destino: '%s'", destino);
    uint32_t tam_destino = strlen(destino);
    uint32_t tam_destino_network = htonl(tam_destino);
    
    if (send(socket_storage, &tam_destino_network, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "TAG: Error al enviar tamaño de destino");
        return;
    }
    
    if (send(socket_storage, destino, tam_destino, MSG_NOSIGNAL) <= 0) {
        log_error(logger, "TAG: Error al enviar contenido de destino");
        return;
    }

    // Esperar respuesta del Storage
    log_info(logger, "TAG: Esperando respuesta del Storage...");
    bool resultado = recibir_respuesta_storage_simple(logger, socket_storage);
    
    if (resultado) {
        log_info(logger, "TAG %s -> %s exitoso", origen, destino);
    } else {
        log_error(logger, "Fallo TAG %s -> %s", origen, destino);
    }
}

static void ejecutar_DELETE(uint32_t id, char* file_tag) {
    log_info(logger, "## Query %u: Ejecutar DELETE %s", id, file_tag);

    // Parsear obligatorio
    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "DELETE parseado: filename='%s', tag='%s'", filename, tag);

    // ENVIAR PC
    enviar_pc_a_storage(current_pc, socket_storage);

    // Enviar OP_DELETE
    int cod_op = htonl(OP_DELETE);
    send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL);

    // ENVIAR DOS STRINGS SEPARADOS
    enviar_string_storage(filename, socket_storage);  // Primer string: filename
    enviar_string_storage(tag, socket_storage);       // Segundo string: tag

    // Esperar respuesta
    bool resultado = recibir_respuesta_storage_simple(logger, socket_storage);
    
    if (resultado) {
        log_info(logger, "DELETE %s:%s exitoso", filename, tag);
    } else {
        log_error(logger, "Fallo DELETE %s:%s", filename, tag);
    }
    
    free(filename);
    free(tag);
}

static void ejecutar_END(uint32_t id) {
    log_info(logger, "## Query %u: Ejecutar END (finalizar query)", id);

    // Enviar finalización al Master
    op_code cod_op = QUERY_FINALIZADA;
    send(socket_master, &cod_op, sizeof(op_code), MSG_NOSIGNAL);

    // Esperar confirmación del Master
    int respuesta_network;
    ssize_t bytes_recv = recv(socket_master, &respuesta_network, sizeof(int), MSG_WAITALL);
    
    if (bytes_recv > 0) {
        int respuesta = ntohl(respuesta_network);
        if (respuesta == OP_OK) {
            log_info(logger, "END exitoso - fin de query %u", id);
        } else {
            log_error(logger, "Master respondió con error al END de query %u", id);
        }
    } else {
        log_error(logger, "No se recibió confirmación del Master para END de query %u", id);
    }

    // Informar al Storage también
    int cod_op_storage = htonl(OP_END);
    send(socket_storage, &cod_op_storage, sizeof(int), MSG_NOSIGNAL);
}
