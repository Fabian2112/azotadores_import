#include "queryHelper.h"
#include "memoryHelper.h"

// CONSTANTES
#define FILES_DIR "files"
#define METADATA_FILENAME "metadata.config"

static bool ejecutar_CREATE(uint32_t id, char* file_tag);
static bool ejecutar_TRUNCATE(uint32_t id, char* file_tag, char* size);
static bool ejecutar_WRITE(uint32_t id, char* file_tag, char* direccion, char* contenido);
static bool ejecutar_READ(uint32_t id, char* file_tag, char* direccion, char* size);
static bool ejecutar_TAG(uint32_t id, char* origen, char* destino);
static bool ejecutar_COMMIT(uint32_t id, char* file_tag);
static bool ejecutar_FLUSH(uint32_t id, char* file_tag);
static bool ejecutar_DELETE(uint32_t id, char* file_tag);

static t_query_instruccion instruccion_from_string(const char* str);
extern bool recibir_respuesta_storage_simple(t_log* logger, int socket);
extern t_buffer* recibir_pagina_storage(t_log* logger, int socket);

uint32_t current_pc = 0;

// FUNCIONES AUXILIARES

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

// Función auxiliar para enviar PC al Storage
static void enviar_pc_a_storage(uint32_t pc, int socket) {
    // ✅ VERIFICAR QUE EL SOCKET SEA VÁLIDO
    if (socket < 0) {
        log_warning(logger, "Socket de storage inválido, saltando envío de PC");
        return;
    }

    // ✅ LOG MEJORADO
    log_info(logger, "📤 Enviando PC al Storage: %u", pc);
    
    // Enviar código especial para PC primero
    int cod_op_pc = htonl(OP_PROGRAM_COUNTER); // OP_PROGRAM_COUNTER debe ser 300
    ssize_t bytes_sent = send(socket, &cod_op_pc, sizeof(int), MSG_NOSIGNAL);
    
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar código OP_PROGRAM_COUNTER al Storage");
        return;
    }
    
    // Luego enviar el valor del PC
    uint32_t pc_network = htonl(pc);
    bytes_sent = send(socket, &pc_network, sizeof(uint32_t), MSG_NOSIGNAL);
    
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar valor de PC al Storage");
        return;
    }
    
    log_info(logger, "✅ PC enviado exitosamente al Storage: %u", pc);
}


// FUNCIONES DE EJECUCION
bool ejecutar_instruccion(uint32_t id, const char* line, uint32_t pc) {
    log_info(logger, "## Query %u: Ejecutando instrucción: %s", id, line);
    
    if (!line || strlen(line) == 0) return true;

    char* copia = strdup(line);
    char* token = strtok(copia, " ");
    if (!token) {
        free(copia);
        return true;
    }

    t_query_instruccion inst = instruccion_from_string(token);
    
    char* arg1 = strtok(NULL, " ");
    char* arg2 = strtok(NULL, " ");
    char* arg3 = strtok(NULL, " ");
    
    bool resultado = true;
    
    switch (inst) {
        case QUERY_INST_CREATE:
            if (arg1) {
                resultado = ejecutar_CREATE(id, arg1);
            } else {
                log_error(logger, "## Query %u: CREATE requiere parámetro file:tag", id);
                resultado = false;
            }
            break;
            
        case QUERY_INST_TRUNCATE:
            if (arg1 && arg2) {
                resultado = ejecutar_TRUNCATE(id, arg1, arg2);
            } else {
                log_error(logger, "## Query %u: TRUNCATE requiere parámetros file:tag y size", id);
                resultado = false;
            }
            break;
            
        case QUERY_INST_WRITE:
            if (arg1 && arg2 && arg3) {
                resultado = ejecutar_WRITE(id, arg1, arg2, arg3);
            } else {
                log_error(logger, "## Query %u: WRITE requiere parámetros file:tag, dirección y contenido", id);
                resultado = false;
            }
            break;
            
        case QUERY_INST_READ:
            if (arg1 && arg2 && arg3) {
                resultado = ejecutar_READ(id, arg1, arg2, arg3);
            } else {
                log_error(logger, "## Query %u: READ requiere parámetros file:tag, dirección y size", id);
                resultado = false;
            }
            break;
            
        case QUERY_INST_TAG:
            if (arg1 && arg2) {
                resultado = ejecutar_TAG(id, arg1, arg2);
            } else {
                log_error(logger, "## Query %u: TAG requiere parámetros origen y destino", id);
                resultado = false;
            }
            break;
            
        case QUERY_INST_COMMIT:
            if (arg1) {
                resultado = ejecutar_COMMIT(id, arg1);
            } else {
                log_error(logger, "## Query %u: COMMIT requiere parámetro file:tag", id);
                resultado = false;
            }
            break;
            
        case QUERY_INST_FLUSH:
            if (arg1) {
                resultado = ejecutar_FLUSH(id, arg1);
            } else {
                log_error(logger, "## Query %u: FLUSH requiere parámetro file:tag", id);
                resultado = false;
            }
            break;
            
        case QUERY_INST_DELETE:
            if (arg1) {
                resultado = ejecutar_DELETE(id, arg1);
            } else {
                log_error(logger, "## Query %u: DELETE requiere parámetro file:tag", id);
                resultado = false;
            }
            break;
            
        case QUERY_INST_END:
            ejecutar_END(id);
            // END siempre es exitoso, no afecta el resultado de la query
            resultado = true;
            break;
            
        default:
            log_error(logger, "## Query %u: Instrucción desconocida: %s", id, line);
            resultado = false;
            break;
    }

    free(copia);
    return resultado;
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



// IMPLEMENTACION DE OPERACIONES

static bool ejecutar_CREATE(uint32_t id, char* file_tag) {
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
    return resultado;
}


static bool ejecutar_TRUNCATE(uint32_t id, char* file_tag, char* size_str) {
    int32_t size = (uint32_t)atoi(size_str);
    log_info(logger, "## Query %u: Ejecutar TRUNCATE %s %u", id, file_tag, size);

    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "TRUNCATE parseado: filename='%s', tag='%s', size=%u", filename, tag, size);

    enviar_pc_a_storage(current_pc, socket_storage);

    if (socket_storage < 0) {
        log_error(logger, "Socket de storage inválido");
        free(filename);
        free(tag);
        return false;  // CORREGIDO: retornar false en lugar de return sin valor
    }

    int cod_op = htonl(OP_TRUNCATE);
    send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL);

    log_info(logger, "Enviando TRUNCATE para %s:%s al Storage", filename, tag);
    
    enviar_string_storage(filename, socket_storage);
    enviar_string_storage(tag, socket_storage);
    
    uint32_t size_network = htonl(size);
    if (send(socket_storage, &size_network, sizeof(uint32_t), MSG_NOSIGNAL) != sizeof(uint32_t)) {
        log_error(logger, "Error enviando tamaño en TRUNCATE");
        free(filename);
        free(tag);
        return false;  // CORREGIDO: retornar false en lugar de return sin valor
    }
    
    bool resultado = recibir_respuesta_storage_simple(logger, socket_storage);
    
    if (resultado) {
        log_info(logger, "TRUNCATE %s:%s exitoso", filename, tag);
    } else {
        log_error(logger, "Fallo TRUNCATE %s:%s", filename, tag);
        enviar_error_a_master(id, "TRUNCATE falló");
    }
    
    free(filename);
    free(tag);
    usleep(50000);
    return resultado;
}

static bool ejecutar_WRITE(uint32_t id, char* file_tag, char* direccion_str, char* contenido) {
    uint32_t direccion = (uint32_t)atoi(direccion_str);
    uint32_t nro_pagina = direccion / WORKER_BLOCK_SIZE;
    uint32_t offset = direccion % WORKER_BLOCK_SIZE;

    log_info(logger, "## Query %u: Ejecutar WRITE %s dir=%u (pag=%u, offset=%u) contenido='%s'", 
             id, file_tag, direccion, nro_pagina, offset, contenido);

    // Parsear file_tag en filename y tag
    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "WRITE Storage parseado: filename='%s', tag='%s', pagina=%u", filename, tag, nro_pagina);

    log_info(logger, "Enviando WRITE para %s:%s al Storage - página %u", filename, tag, nro_pagina);

    // ENVIAR PC
    enviar_pc_a_storage(current_pc, socket_storage);

    // Enviar código de operación WRITE al Storage
    int cod_op_write = htonl(OP_WRITE);
    if (send(socket_storage, &cod_op_write, sizeof(int), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error al enviar OP_WRITE al Storage");
        free(filename);
        free(tag);
        return false;
    }

    log_info(logger, "Enviando WRITE para %s:%s al Storage", filename, tag);
    
    // Enviar filename
    enviar_string_storage(filename, socket_storage);
    
    // Enviar tag
    enviar_string_storage(tag, socket_storage);
    
    // Enviar número de página
    uint32_t pagina_network = htonl(nro_pagina);
    if (send(socket_storage, &pagina_network, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error al enviar número de página");
        free(filename);
        free(tag);
        return false;
    }
    
    // Enviar datos
    size_t block_size = BLOCK_SIZE_BYTES;
    void* data = malloc(block_size);
    if (!data) {
        log_error(logger, "Error al allocar datos para WRITE Storage");
        free(filename);
        free(tag);
        return false;
    }
    
    // Simular datos
    memset(data, 0, block_size);
    if (contenido) {
        size_t len = strlen(contenido);
        if (len > block_size) len = block_size;
        memcpy(data, contenido, len);
    }

    // Enviar tamaño de datos
    uint32_t data_size_network = htonl((uint32_t)block_size);
    if (send(socket_storage, &data_size_network, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error enviando tamaño de datos");
        free(data);
        free(filename);
        free(tag);
        return false;
    }
    
    // Enviar datos
    if (send(socket_storage, data, block_size, MSG_NOSIGNAL) != (ssize_t)block_size) {
        log_error(logger, "Error enviando datos en WRITE Storage");
        free(data);
        free(filename);
        free(tag);
        return false;
    }
    
    free(data);

    // Esperar respuesta del Storage
    bool resultado = recibir_respuesta_storage_simple(logger, socket_storage);
    
    if (resultado) {
        log_info(logger, "WRITE Storage %s:%s exitoso", filename, tag);
    } else {
        log_error(logger, "Fallo WRITE Storage %s:%s", filename, tag);
        enviar_error_a_master(id, "WRITE falló");
    }
    
    free(filename);
    free(tag);
    return resultado;
}

static bool ejecutar_FLUSH(uint32_t id, char* file_tag) {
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
    return resultado;
}

static bool ejecutar_COMMIT(uint32_t id, char* file_tag) {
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
    return resultado;
}

static bool ejecutar_READ(uint32_t id, char* file_tag, char* direccion_str, char* size_str) {
    uint32_t direccion = (uint32_t)atoi(direccion_str);
    uint32_t size = (uint32_t)atoi(size_str);
    uint32_t nro_pagina = direccion / WORKER_BLOCK_SIZE;
    uint32_t offset = direccion % WORKER_BLOCK_SIZE;

    log_info(logger, "## Query %u: Ejecutar READ %s dir=%u size=%u (pag=%u, offset=%u)", 
             id, file_tag, direccion, size, nro_pagina, offset);

    // ✅ ENVIAR PC ACTUALIZADO
    if (socket_storage >= 0) {
        enviar_pc_a_storage(current_pc, socket_storage);
    }

    // Enviar código de operación READ al Storage
    int cod_op = OP_READ;
    int cod_op_network = htonl(cod_op);
    ssize_t bytes_sent = send(socket_storage, &cod_op_network, sizeof(int), MSG_NOSIGNAL);
    
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar OP_READ al Storage: %s", strerror(errno));
        enviar_error_a_master(id, "Error de comunicación con Storage");
        return false;
    }
    
    log_info(logger, "OP_READ enviado al Storage (código: %d)", cod_op);
    
    // Enviar file_tag COMPLETO
    uint32_t tam_file_tag = strlen(file_tag);
    uint32_t tam_file_tag_network = htonl(tam_file_tag);
    
    bytes_sent = send(socket_storage, &tam_file_tag_network, sizeof(uint32_t), MSG_NOSIGNAL);
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar tamaño de file_tag: %s", strerror(errno));
        enviar_error_a_master(id, "Error de comunicación con Storage");
        return false;
    }
    
    bytes_sent = send(socket_storage, file_tag, tam_file_tag, MSG_NOSIGNAL);
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar file_tag: %s", strerror(errno));
        enviar_error_a_master(id, "Error de comunicación con Storage");
        return false;
    }
    
    log_info(logger, "file_tag enviado al Storage: '%s' (%u bytes)", file_tag, tam_file_tag);
    
    // Enviar número de página
    uint32_t pagina_network = htonl(nro_pagina);
    bytes_sent = send(socket_storage, &pagina_network, sizeof(uint32_t), MSG_NOSIGNAL);
    
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar página: %s", strerror(errno));
        enviar_error_a_master(id, "Error de comunicación con Storage");
        return false;
    }
    
    log_info(logger, "Página enviada al Storage: %u (PC: %u)", nro_pagina, current_pc);

    // ESPERAR RESPUESTA DEL STORAGE
    log_info(logger, "Esperando respuesta del Storage...");

    t_buffer* resp_buffer = recibir_pagina_storage(logger, socket_storage);
    
    if (!resp_buffer) {
        log_error(logger, "ERROR: NO SE RECIBIÓ RESPUESTA STORAGE");
        enviar_error_a_master(id, "Error al leer del Storage");
        return false;
    }

    log_info(logger, "Página %u de %s recibida desde Storage (%u bytes, PC: %u)", 
             nro_pagina, file_tag, resp_buffer->size, current_pc);

    // Extraer datos solicitados
    if (offset + size > BLOCK_SIZE_BYTES) {
        log_warning(logger, "READ supera límite de página: file=%s pag=%u offset=%u size=%u -> ajustado a %u", 
                    file_tag, nro_pagina, offset, size, BLOCK_SIZE_BYTES - offset);
        size = BLOCK_SIZE_BYTES - offset;
    }

    char* buffer = malloc(size + 1);
    if (!buffer) {
        log_error(logger, "Error al allocar buffer para datos READ");
        if (resp_buffer->stream) free(resp_buffer->stream);
        free(resp_buffer);
        return false;
    }

    memcpy(buffer, (char*)resp_buffer->stream + offset, size);
    buffer[size] = '\0';

    log_info(logger, "READ %s -> '%s' (pag=%u, offset=%u, size=%u, PC=%u)", 
             file_tag, buffer, nro_pagina, offset, size, current_pc);

    // ENVIAR RESULTADO AL MASTER
    enviar_resultado_read_a_master(id, buffer, size);

    free(buffer);
    
    // Liberar el buffer de respuesta
    if (resp_buffer->stream) free(resp_buffer->stream);
    free(resp_buffer);
    
    return true;
}

static bool ejecutar_TAG(uint32_t id, char* origen, char* destino) {
    log_info(logger, "## Query %u: Ejecutar TAG %s -> %s", id, origen, destino);

    // DECLARAR VARIABLES AL INICIO
    char* filename_origen = NULL;
    char* source_tag = NULL;
    char* filename_destino = NULL;
    char* dest_tag = NULL;
    char* origen_completo = NULL;
    char* destino_completo = NULL;
    bool resultado = false;

    // Parsear origen
    char* separador = strchr(origen, ':');
    if (separador) {
        *separador = '\0';
        filename_origen = strdup(origen);
        source_tag = strdup(separador + 1);
        *separador = ':'; // Restaurar para construir origen_completo
    } else {
        filename_origen = strdup(origen);
        source_tag = strdup("BASE");
    }
    
    // Parsear destino
    separador = strchr(destino, ':');
    if (separador) {
        *separador = '\0';
        filename_destino = strdup(destino);
        dest_tag = strdup(separador + 1);
        *separador = ':'; // Restaurar para construir destino_completo
    } else {
        filename_destino = strdup(filename_origen);
        dest_tag = strdup(destino);
    }
    
    // Verificar que coincidan los filenames
    if (strcmp(filename_origen, filename_destino) != 0) {
        log_error(logger, "TAG: No se permite copia entre archivos diferentes");
        goto cleanup;
    }
    
    // Construir strings completos formato filename:tag para enviar al Storage
    origen_completo = malloc(strlen(filename_origen) + strlen(source_tag) + 2);
    sprintf(origen_completo, "%s:%s", filename_origen, source_tag);
    
    destino_completo = malloc(strlen(filename_destino) + strlen(dest_tag) + 2);
    sprintf(destino_completo, "%s:%s", filename_destino, dest_tag);
    
    log_info(logger, "TAG parseado: %s -> %s", origen_completo, destino_completo);

    enviar_pc_a_storage(current_pc, socket_storage);

    int cod_op = htonl(OP_TAG);
    if (send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "TAG: Error al enviar código de operación");
        goto cleanup;
    }
    
    // Enviar origen completo (filename:tag)
    uint32_t tam_origen = strlen(origen_completo) + 1;
    uint32_t tam_origen_network = htonl(tam_origen);
    if (send(socket_storage, &tam_origen_network, sizeof(uint32_t), MSG_NOSIGNAL) <= 0 ||
        send(socket_storage, origen_completo, tam_origen, MSG_NOSIGNAL) <= 0) {
        log_error(logger, "TAG: Error al enviar origen");
        goto cleanup;
    }
    
    // Enviar destino completo (filename:tag)
    uint32_t tam_destino = strlen(destino_completo) + 1;
    uint32_t tam_destino_network = htonl(tam_destino);
    if (send(socket_storage, &tam_destino_network, sizeof(uint32_t), MSG_NOSIGNAL) <= 0 ||
        send(socket_storage, destino_completo, tam_destino, MSG_NOSIGNAL) <= 0) {
        log_error(logger, "TAG: Error al enviar destino");
        goto cleanup;
    }

    resultado = recibir_respuesta_storage_simple(logger, socket_storage);
    
    if (resultado) {
        log_info(logger, "TAG %s -> %s exitoso", origen_completo, destino_completo);
    } else {
        log_error(logger, "Fallo TAG %s -> %s", origen_completo, destino_completo);
        enviar_error_a_master(id, "TAG falló");
    }

cleanup:
    // Limpieza segura
    if (filename_origen) free(filename_origen);
    if (source_tag) free(source_tag);
    if (filename_destino) free(filename_destino);
    if (dest_tag) free(dest_tag);
    if (origen_completo) free(origen_completo);
    if (destino_completo) free(destino_completo);
    
    return resultado;
}

static bool ejecutar_DELETE(uint32_t id, char* file_tag) {
    log_info(logger, "## Query %u: Ejecutar DELETE %s", id, file_tag);

    // DECLARAR VARIABLES
    char* filename = NULL;
    char* tag = NULL;
    bool resultado = false;

    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "DELETE parseado: filename='%s', tag='%s'", filename, tag);

    enviar_pc_a_storage(current_pc, socket_storage);

    int cod_op = htonl(OP_DELETE);
    send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL);

    log_info(logger, "Enviando DELETE para %s:%s al Storage", filename, tag);
    
    enviar_string_storage(file_tag, socket_storage);

    resultado = recibir_respuesta_storage_simple(logger, socket_storage);
    
    if (resultado) {
        log_info(logger, "DELETE %s:%s exitoso", filename, tag);
        memory_liberar_archivo(file_tag);
    } else {
        log_error(logger, "Fallo DELETE %s:%s", filename, tag);
        enviar_error_a_master(id, "DELETE falló");
    }
    
    // Limpieza
    free(filename);
    free(tag);
    
    return resultado;
}

// En queryHelper.c - Simplificar ejecutar_END

bool ejecutar_END(uint32_t id) {
    log_info(logger, "## Query %u: Ejecutar END (finalizar query)", id);

    // ✅ ENVIAR PC FINAL AL STORAGE ANTES DE FINALIZAR
    if (socket_storage >= 0) {
        log_info(logger, "Enviando PC final al Storage: %u", current_pc);
        enviar_pc_a_storage(current_pc, socket_storage);
    }

    // 1. Enviar END al Master (201)
    op_code cod_op = END;
    ssize_t bytes_sent = send(socket_master, &cod_op, sizeof(op_code), MSG_NOSIGNAL);
    
    if (bytes_sent <= 0) {
        log_error(logger, "❌ Error al enviar END al Master para query %u", id);
        return false;
    }
    
    log_info(logger, "✅ END (201) enviado al Master para query %u (PC: %u)", id, current_pc);

    // 2. Informar al Storage con OP_END (209) si está conectado
    if (socket_storage != -1) {
        int cod_op_storage = htonl(OP_END);
        bytes_sent = send(socket_storage, &cod_op_storage, sizeof(int), MSG_NOSIGNAL);
        
        if (bytes_sent <= 0) {
            log_warning(logger, "Error al enviar OP_END al Storage");
        } else {
            // Enviar ID del worker al Storage
            uint32_t tam_id = strlen(WORKER_ID) + 1;
            uint32_t tam_id_network = htonl(tam_id);
            send(socket_storage, &tam_id_network, sizeof(uint32_t), MSG_NOSIGNAL);
            send(socket_storage, WORKER_ID, tam_id, MSG_NOSIGNAL);
            
            log_info(logger, "✅ OP_END (209) enviado al Storage para worker %s", WORKER_ID);
        }
    }

    log_info(logger, "✅ Query %u finalizada correctamente con END (PC final: %u)", id, current_pc);
    
    // ✅ NO RESETEAR current_pc aquí - se hace en ejecutar_query
    
    return true;
}