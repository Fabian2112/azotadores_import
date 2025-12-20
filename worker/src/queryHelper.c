#include "queryHelper.h"
#include "memoryHelper.h"



// CONSTANTES
#define FILES_DIR "files"
#define METADATA_FILENAME "metadata.config"

static bool ejecutar_CREATE(uint32_t id, char* file_tag);
static bool ejecutar_READ(uint32_t id, char* file_tag, char* direccion, char* size);
static bool ejecutar_COMMIT(uint32_t id, char* file_tag);

static bool ejecutar_DELETE(uint32_t id, char* file_tag);

t_query_instruccion instruccion_from_string(const char* str);
static bool flush_paginas_modificadas_en_memoria(const char* file_tag);

uint32_t current_pc = 0;
uint32_t current_query_id = 1;

// FUNCIONES AUXILIARES

static bool flush_paginas_modificadas_en_memoria_interruptible(const char* file_tag) {
    if (!memoria || !file_tag) return true;

    // ✅ VERIFICAR DESALOJO AL INICIO
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        return true;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    t_tabla_paginas_interna* tabla = memory_get_tabla(file_tag);
    if (!tabla) return true;

    bool ok = true;
    int total_paginas = list_size(tabla->paginas);

    for (int i = 0; i < total_paginas; i++) {
        // ✅ VERIFICAR DESALOJO ANTES DE CADA PÁGINA
        pthread_mutex_lock(&worker_state->mutex);
        if (worker_state->debe_desalojar) {
            pthread_mutex_unlock(&worker_state->mutex);
            log_warning(logger, "Flush páginas interrumpido por desalojo");
            return ok;
        }
        pthread_mutex_unlock(&worker_state->mutex);
        
        t_pagina* pag = list_get(tabla->paginas, i);

        if (!pag || !pag->presente || !pag->modificada) {
            continue;
        }

        void* marco_ptr = memory_get_marco_ptr(pag->marco);
        
        // ✅ USAR VERSIÓN INTERRUPTIBLE DE ESCRITURA
        bool write_ok = storage_escribir_pagina_interruptible(
            file_tag, pag->nro_pagina, marco_ptr, memoria->tam_pagina);

        if (write_ok) {
            pag->modificada = false;
        } else {
            ok = false;
            // ✅ VERIFICAR SI FUE POR DESALOJO
            pthread_mutex_lock(&worker_state->mutex);
            if (worker_state->debe_desalojar) {
                pthread_mutex_unlock(&worker_state->mutex);
                log_warning(logger, "Escritura página interrumpida por desalojo");
                return ok;
            }
            pthread_mutex_unlock(&worker_state->mutex);
        }
    }

    return ok;
}

// Versión original manteniendo compatibilidad
static bool flush_paginas_modificadas_en_memoria(const char* file_tag) {
    if (!memoria || !file_tag) return true;

    t_tabla_paginas_interna* tabla = memory_get_tabla(file_tag);
    if (!tabla) return true;

    bool ok = true;
    int total_paginas = list_size(tabla->paginas);

    for (int i = 0; i < total_paginas; i++) {
        t_pagina* pag = list_get(tabla->paginas, i);

        if (!pag || !pag->presente || !pag->modificada) {
            continue;
        }

        void* marco_ptr = memory_get_marco_ptr(pag->marco);
        bool write_ok = storage_escribir_pagina(file_tag, pag->nro_pagina, marco_ptr, memoria->tam_pagina);

        if (write_ok) {
            pag->modificada = false;
        } else {
            ok = false;
        }
    }

    return ok;
}

t_query_instruccion instruccion_from_string(const char* str) {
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

bool enviar_string_storage_interruptible(const char* str, int socket) {
    // ✅ VERIFICAR DESALOJO ANTES DE ENVIAR
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar || worker_state->cancelar_envios) {
        pthread_mutex_unlock(&worker_state->mutex);
        return false;
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    uint32_t tam_str = htonl((uint32_t)(strlen(str) + 1));
    
    // Enviar tamaño
    if (send(socket, &tam_str, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "Envío tamaño string interrumpido por desalojo");
        }
        return false;
    }
    
    // Enviar string
    if (send(socket, str, strlen(str) + 1, MSG_NOSIGNAL) <= 0) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "Envío string interrumpido por desalojo");
        }
        return false;
    }
    
    return true;
}

// Versión original manteniendo compatibilidad
static void enviar_string_storage(const char* str, int socket) {
    uint32_t tam_str = htonl((uint32_t)(strlen(str) + 1));
    send(socket, &tam_str, sizeof(uint32_t), MSG_NOSIGNAL);
    send(socket, str, strlen(str) + 1, MSG_NOSIGNAL);
}


// Función auxiliar para enviar PC al Storage
static void enviar_pc_a_storage(uint32_t pc, int socket) {
    if (socket < 0) {
        log_warning(logger, "Socket de storage inválido, saltando envío de PC");
        return;
    }

    log_info(logger, "Enviando PC al Storage: %u", pc);
    
    // Enviar código especial para PC
    int cod_op_pc = htonl(OP_PROGRAM_COUNTER);
    ssize_t bytes_sent = send(socket, &cod_op_pc, sizeof(int), MSG_NOSIGNAL);
    
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar código OP_PROGRAM_COUNTER al Storage");
        return;
    }
    
    // Enviar el valor del PC
    uint32_t pc_network = htonl(pc);
    bytes_sent = send(socket, &pc_network, sizeof(uint32_t), MSG_NOSIGNAL);
    
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar valor de PC al Storage");
        return;
    }
    
    // ESPERAR BREVE CONFIRMACIÓN
    usleep(10000); // 10ms para que el Storage procese
    
    log_info(logger, "PC enviado exitosamente al Storage: %u", pc);
}


static void enviar_pc_a_storage_interruptible(uint32_t pc, int socket) {
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->cancelar_envios || worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_info(logger, "⚠️ Envío de PC cancelado por desalojo");
        return;
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // Llamar a la función original
    enviar_pc_a_storage(pc, socket);
}


bool puede_enviar_a_master(void) {
    pthread_mutex_lock(&worker_state->mutex);
    
    // NO enviar si:
    // 1. Hay desalojo en progreso
    // 2. Master está esperando contexto (no resultados)
    bool puede = !(worker_state->desalojo_en_progreso || 
                   worker_state->master_esperando_contexto ||
                   worker_state->cancelar_envios);
    
    pthread_mutex_unlock(&worker_state->mutex);
    
    return puede;
}


// Función auxiliar para enviar resultado READ al Master
void enviar_resultado_read_a_master(uint32_t query_id, const char* file_tag, 
                                   const char* datos, uint32_t size) {
    log_info(logger, "Enviando resultado READ al Master - Query %u | File: %s | Tamaño: %u bytes", 
             query_id, file_tag, size);

    // ✅ VERIFICAR ANTES DE ENVIAR
    if (!puede_enviar_a_master()) {
        log_warning(logger, "Envío READ cancelado - Query %u", query_id);
        return;
    }

    // ✅ VERIFICAR SI SE DEBEN CANCELAR ENVÍOS
    pthread_mutex_lock(&worker_state->mutex);
    bool cancelar = worker_state->cancelar_envios || worker_state->debe_desalojar;
    pthread_mutex_unlock(&worker_state->mutex);
    
    if (cancelar) {
        log_warning(logger, "🚫 Envío de resultado READ cancelado (desalojo en progreso) - Query %u", 
                   query_id);
        return;
    }

    if (socket_master == -1) {
        log_error(logger, "No hay conexión con el Master");
        return;
    }

    // ═══════════════════════════════════════════════════════════════════════════
    // ✅ FIX: NORMALIZAR DATOS VACÍOS
    // ═══════════════════════════════════════════════════════════════════════════
    
    const char* datos_a_enviar;
    uint32_t size_a_enviar;
    char buffer_vacio[1] = {'\0'};
    
    if (datos == NULL || size == 0) {
        log_warning(logger, "Enviando resultado READ vacío para Query %u (error no crítico)", 
                   query_id);
        // ⚠️ IMPORTANTE: Enviar al menos 1 byte (\0) para que recibir_paquete() no falle
        datos_a_enviar = buffer_vacio;
        size_a_enviar = 1;  // ← Enviar 1 byte en lugar de 0
    } else {
        datos_a_enviar = datos;
        size_a_enviar = size;
    }
    
    // ═══════════════════════════════════════════════════════════════════════════
    // CONSTRUIR PAQUETE
    // ═══════════════════════════════════════════════════════════════════════════
    
    t_paquete* paquete = crear_paquete(RESULTADO_READ, logger);
    
    if (paquete == NULL) {
        log_error(logger, "Error al crear paquete para resultado READ");
        return;
    }
    
    // 1. Query ID (4 bytes)
    agregar_a_paquete(paquete, &query_id, sizeof(uint32_t));
    log_debug(logger, "   [1] Query ID: %u (%zu bytes)", query_id, sizeof(uint32_t));
    
    // 2. File Tag (variable)
    const char* safe_file_tag = file_tag ? file_tag : "unknown:BASE";
    uint32_t tam_file_tag = strlen(safe_file_tag) + 1;
    agregar_a_paquete(paquete, (void*)safe_file_tag, tam_file_tag);
    log_debug(logger, "   [2] File Tag: '%s' (%u bytes)", safe_file_tag, tam_file_tag);
    
    // 3. Tamaño REAL de datos (4 bytes)
    // ⚠️ Enviar el tamaño original (puede ser 0) para que Master lo interprete correctamente
    agregar_a_paquete(paquete, &size, sizeof(uint32_t));
    log_debug(logger, "   [3] Size: %u bytes (%zu bytes)", size, sizeof(uint32_t));
    
    // 4. Datos (mínimo 1 byte)
    agregar_a_paquete(paquete, (void*)datos_a_enviar, size_a_enviar);
    log_debug(logger, "   [4] Datos: %u bytes (enviados: %u)", size, size_a_enviar);
    
    // ═══════════════════════════════════════════════════════════════════════════
    // ENVIAR PAQUETE
    // ═══════════════════════════════════════════════════════════════════════════
    
    log_info(logger, "📤 Enviando paquete RESULTADO_READ:");

    enviar_paquete(paquete, socket_master);
    
    log_info(logger, "✅ Resultado READ enviado al Master - Query %u", query_id);
    
    eliminar_paquete(paquete);
}



static bool ejecutar_READ_mejorado(uint32_t id, char* file_tag, 
                                   char* direccion_str, char* size_str) {
    uint32_t direccion = (uint32_t)atoi(direccion_str);
    uint32_t size_solicitado = (uint32_t)atoi(size_str);

    log_info(logger, "## Query %u: Ejecutar READ %s dir=%u size=%u", 
             id, file_tag, direccion, size_solicitado);

    // Verificación inicial
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "READ cancelado por desalojo - Query %u", id);
        return true; // No es error crítico
    }
    pthread_mutex_unlock(&worker_state->mutex);

    enviar_pc_a_storage_interruptible(worker_state_get_pc(), socket_storage);

    // Calcular bloques
    uint32_t bloque_inicial = direccion / WORKER_BLOCK_SIZE;
    uint32_t offset_inicial = direccion % WORKER_BLOCK_SIZE;
    uint32_t direccion_final = direccion + size_solicitado - 1;
    uint32_t bloque_final = direccion_final / WORKER_BLOCK_SIZE;
    
    log_info(logger, "READ: bloques %u-%u, offset=%u", 
             bloque_inicial, bloque_final, offset_inicial);

    char* buffer_completo = malloc(size_solicitado + 1);
    if (!buffer_completo) {
        log_error(logger, "Error al allocar buffer");
        return true; // No crítico
    }
    memset(buffer_completo, 0, size_solicitado + 1);

    uint32_t total_bytes_leidos = 0;
    uint32_t bytes_restantes = size_solicitado;
    bool lectura_exitosa = true;

    // Leer cada bloque
    for (uint32_t bloque_actual = bloque_inicial; 
         bloque_actual <= bloque_final && bytes_restantes > 0; 
         bloque_actual++) {

        // ✅ VERIFICACIÓN DE DESALOJO ANTES DE CADA BLOQUE
        pthread_mutex_lock(&worker_state->mutex);
        if (worker_state->debe_desalojar) {
            pthread_mutex_unlock(&worker_state->mutex);
            log_warning(logger, "⚠️ READ interrumpido por desalojo en bloque %u", bloque_actual);
            
            // Enviar resultado parcial si hay datos
            if (total_bytes_leidos > 0) {
                enviar_resultado_read_a_master(id, file_tag, buffer_completo, total_bytes_leidos);
            }
            
            free(buffer_completo);
            return true; // Salir limpiamente
        }
        pthread_mutex_unlock(&worker_state->mutex);
        
        uint32_t offset_en_bloque = (bloque_actual == bloque_inicial) ? offset_inicial : 0;
        uint32_t bytes_posibles = WORKER_BLOCK_SIZE - offset_en_bloque;
        uint32_t bytes_a_leer = (bytes_restantes < bytes_posibles) ? 
                                bytes_restantes : bytes_posibles;

        // Solicitar bloque
        int cod_op_network = htonl(OP_READ);
        if (send(socket_storage, &cod_op_network, sizeof(int), MSG_NOSIGNAL) <= 0) {
            // Verificar si fue por desalojo
            pthread_mutex_lock(&worker_state->mutex);
            bool desalojo = worker_state->debe_desalojar;
            pthread_mutex_unlock(&worker_state->mutex);
            
            if (desalojo) {
                log_warning(logger, "⚠️ Send interrumpido por desalojo");
                free(buffer_completo);
                return true;
            }
            
            log_error(logger, "Error al enviar OP_READ");
            lectura_exitosa = false;
            break;
        }

        // Enviar file_tag y número de bloque
        uint32_t tam_tag_network = htonl(strlen(file_tag) + 1);
        send(socket_storage, &tam_tag_network, sizeof(uint32_t), MSG_NOSIGNAL);
        send(socket_storage, file_tag, strlen(file_tag) + 1, MSG_NOSIGNAL);
        
        uint32_t bloque_network = htonl(bloque_actual);
        send(socket_storage, &bloque_network, sizeof(uint32_t), MSG_NOSIGNAL);

        // ✅ RECIBIR CON VERIFICACIÓN DE DESALOJO
        t_buffer* bloque_buffer = recibir_pagina_storage_interruptible(logger, socket_storage);
        
        if (!bloque_buffer) {
            // Verificar si fue por desalojo
            pthread_mutex_lock(&worker_state->mutex);
            bool desalojo = worker_state->debe_desalojar;
            pthread_mutex_unlock(&worker_state->mutex);
            
            if (desalojo) {
                log_warning(logger, "⚠️ Recepción interrumpida por desalojo");
                free(buffer_completo);
                return true; // Salir limpiamente
            }
            
            log_error(logger, "Error al recibir bloque %u", bloque_actual);
            lectura_exitosa = false;
            break;
        }

        // Copiar datos
        uint32_t bytes_disponibles = bloque_buffer->size - offset_en_bloque;
        uint32_t bytes_a_copiar = (bytes_disponibles < bytes_a_leer) ? 
                                 bytes_disponibles : bytes_a_leer;

        memcpy(buffer_completo + total_bytes_leidos, 
               (char*)bloque_buffer->stream + offset_en_bloque, 
               bytes_a_copiar);
        
        total_bytes_leidos += bytes_a_copiar;
        bytes_restantes -= bytes_a_copiar;

        free(bloque_buffer->stream);
        free(bloque_buffer);
    }

    // Verificación final antes de enviar resultado
    pthread_mutex_lock(&worker_state->mutex);
    bool cancelar = worker_state->cancelar_envios || worker_state->debe_desalojar;
    pthread_mutex_unlock(&worker_state->mutex);
    
    if (cancelar) {
        log_warning(logger, "⚠️ Resultado READ cancelado por desalojo");
        free(buffer_completo);
        return true;
    }

    // Enviar resultado
    if (lectura_exitosa && total_bytes_leidos > 0) {
        buffer_completo[total_bytes_leidos] = '\0';
        enviar_resultado_read_a_master(id, file_tag, buffer_completo, total_bytes_leidos);
    } else {
        char resultado_vacio[1] = {'\0'};
        enviar_resultado_read_a_master(id, file_tag, resultado_vacio, 0);
    }
    
    free(buffer_completo);
    return true; // Siempre continuar
}



// FUNCIONES DE EJECUCION
bool ejecutar_instruccion(uint32_t id, const char* line, uint32_t pc) {
    // Chequeo adicional al inicio de cada instrucción
    if (worker_state_debe_desalojar()) {
        log_warning(logger, "Desalojo detectado al iniciar instrucción PC=%u", pc);
        return false; // Detener ejecución
    }

    log_info(logger, "# Query %u: Ejecutando instrucción: %s", id, line);
    
    if (!line || strlen(line) == 0) return true;

    char* copia = strdup(line);
    char* token = strtok(copia, " ");
    if (!token) {
        free(copia);
        return true;
    }

    // LOG DETALLADO DE PARSING
    log_info(logger, "# Query %u: Token principal: '%s'", id, token);
    t_query_instruccion inst = instruccion_from_string(token);
    
    char* arg1 = strtok(NULL, " ");
    char* arg2 = strtok(NULL, " ");
    char* arg3 = strtok(NULL, " ");

    log_info(logger, "# Query %u: Args: '%s' '%s' '%s'", id, 
             arg1 ? arg1 : "NULL", 
             arg2 ? arg2 : "NULL", 
             arg3 ? arg3 : "NULL");
    
    bool resultado = true;
    bool es_critica = false;
    
    switch (inst) {
        case QUERY_INST_CREATE:
            if (arg1) {
                resultado = ejecutar_CREATE(id, arg1);
                es_critica = true;
            } else {
                log_error(logger, "CREATE requiere parámetro file:tag");
                resultado = false;
                es_critica = true;
            }
            break;
            
        case QUERY_INST_TRUNCATE:
            if (arg1 && arg2) {
                resultado = ejecutar_TRUNCATE(id, arg1, arg2);
            } else {
                log_error(logger, "TRUNCATE requiere 2 parámetros");
                resultado = false;
            }
            break;
            
        case QUERY_INST_WRITE:
            if (arg1 && arg2 && arg3) {
                resultado = ejecutar_WRITE_mejorado(id, arg1, arg2, arg3);
            } else {
                log_error(logger, "WRITE requiere 3 parámetros");
                resultado = false;
            }
            break;
            
        case QUERY_INST_READ:
            if (arg1 && arg2 && arg3) {
                resultado = ejecutar_READ_mejorado(id, arg1, arg2, arg3);
                es_critica = false; // READ no detiene la query
            } else {
                log_error(logger, "READ requiere 3 parámetros");
                resultado = false;
                es_critica = false;
            }
            break;
            
        case QUERY_INST_TAG:
            if (arg1 && arg2) {
                resultado = ejecutar_TAG_mejorado(id, arg1, arg2);
            } else {
                log_error(logger, "TAG requiere 2 parámetros");
                resultado = false;
            }
            break;
            
        case QUERY_INST_COMMIT:
            if (arg1) {
                resultado = ejecutar_COMMIT(id, arg1);
            } else {
                log_error(logger, "COMMIT requiere parámetro");
                resultado = false;
            }
            break;
            
        case QUERY_INST_FLUSH:
            if (arg1) {
                resultado = ejecutar_FLUSH_mejorado(id, arg1);
            } else {
                log_error(logger, "FLUSH requiere parámetro");
                resultado = false;
            }
            break;
            
        case QUERY_INST_DELETE:
            if (arg1) {
                resultado = ejecutar_DELETE(id, arg1);
            } else {
                log_error(logger, "DELETE requiere parámetro");
                resultado = false;
            }
            break;
            
        case QUERY_INST_END:
            ejecutar_END(id);
            resultado = true;
            break;
            
        default:
            log_error(logger, "Instrucción desconocida: %s", line);
            resultado = false;
            break;
    }

    free(copia);

    // Solo detener si es operación crítica que falló
    if (!resultado && es_critica) {
        log_error(logger, "Error crítico en PC=%u - Abortando query", pc);
        return false;
    }

    if (!resultado) {
        log_warning(logger, "Operación no ejecutada en PC=%u, continuando", pc);
    }

    return true;
}

void enviar_mensaje_storage(op_code codigo, void* buffer, size_t size, int socket) {
    t_paquete* paquete = crear_paquete(codigo, logger);
    agregar_a_paquete(paquete, buffer, size);
    enviar_paquete(paquete, socket);
    eliminar_paquete(paquete);
}

// IMPLEMENTACION DE OPERACIONES

static bool ejecutar_CREATE(uint32_t id, char* file_tag) {
    log_info(logger, "# Query %u: Ejecutar CREATE %s", id, file_tag);

    // Parsear file_tag en filename y tag
    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "CREATE parseado: filename='%s', tag='%s'", filename, tag);

    // ENVIAR PC ANTES DE LA OPERACIÓN
     enviar_pc_a_storage_interruptible(worker_state_get_pc(), socket_storage);

    // Enviar código de operación
    int cod_op = htonl(OP_CREATE);
    if (send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error al enviar OP_CREATE al Storage");
        free(filename);
        free(tag);
        return false;
    }

    log_info(logger, "Enviando CREATE para %s:%s al Storage", filename, tag);
    
    // Enviar filename
    enviar_string_storage(filename, socket_storage);
    
    // Enviar tag
    enviar_string_storage(tag, socket_storage);

    // Esperar respuesta
    bool resultado = recibir_respuesta_storage_simple_interruptible(logger, socket_storage);
    
    // VERIFICACIÓN ESTRICTA
    if (resultado) {
        log_info(logger, "CREATE %s:%s exitoso en Storage", filename, tag);
    } else {
        log_error(logger, "CREATE %s:%s falló en Storage", filename, tag);
        // DETENER LA QUERY INMEDIATAMENTE SI EL CREATE FALLA
        enviar_error_a_master(id, "CREATE falló - no se puede continuar la query");
    }
    
    free(filename);
    free(tag);
    return resultado;  // Si esto es false, la query debería detenerse
}


bool ejecutar_TRUNCATE_interruptible(uint32_t id, char* file_tag, char* size_str, uint32_t pc) {
    // Verificar desalojo antes de comenzar
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar || worker_state->cancelar_envios) {
        pthread_mutex_unlock(&worker_state->mutex);
        return true; // No es crítico, permitir continuar
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // Resto del código normal...
    return ejecutar_TRUNCATE_mejorado(id, file_tag, size_str);
}

bool ejecutar_TRUNCATE_mejorado(uint32_t id, char* file_tag, char* size_str) {
    int32_t size = (uint32_t)atoi(size_str);
    log_info(logger, "## Query %u: Ejecutar TRUNCATE %s %u", id, file_tag, size);

    // ✅ VERIFICACIÓN INICIAL DE DESALOJO
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "TRUNCATE cancelado por desalojo - Query %u", id);
        return true; // No es error crítico
    }
    pthread_mutex_unlock(&worker_state->mutex);

    // DECLARAR VARIABLES
    char* filename = NULL;
    char* tag = NULL;
    bool resultado = false;
    bool operacion_interrumpida = false;

    // Parsear file_tag
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "TRUNCATE parseado: filename='%s', tag='%s', size=%u", filename, tag, size);

    // ✅ ENVIAR PC CON VERIFICACIÓN DE DESALOJO
    enviar_pc_a_storage_interruptible(worker_state_get_pc(), socket_storage);

    // ✅ VERIFICAR SOCKET Y DESALOJO
    pthread_mutex_lock(&worker_state->mutex);
    bool desalojo_actual = worker_state->debe_desalojar;
    pthread_mutex_unlock(&worker_state->mutex);
    
    if (desalojo_actual) {
        log_warning(logger, "TRUNCATE interrumpido antes de verificar socket");
        operacion_interrumpida = true;
        goto cleanup;
    }
    
    if (socket_storage < 0) {
        log_error(logger, "Socket de storage inválido");
        // NO ES CRÍTICO - CONTINUAR QUERY
        log_warning(logger, "## Query %u: Socket storage inválido, continuando query", id);
        goto cleanup;
    }

    // ✅ VERIFICAR DESALOJO ANTES DE ENVIAR CÓDIGO
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "TRUNCATE interrumpido antes de enviar OP_TRUNCATE");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    int cod_op = htonl(OP_TRUNCATE);
    if (send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL) <= 0) {
        // Verificar si fue por desalojo
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío OP_TRUNCATE interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        
        log_error(logger, "Error al enviar OP_TRUNCATE");
        goto cleanup;
    }

    log_info(logger, "Enviando TRUNCATE para %s:%s al Storage", filename, tag);
    
    // ✅ VERIFICAR DESALOJO ANTES DE ENVIAR FILENAME
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "TRUNCATE interrumpido antes de enviar filename");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // Enviar filename
    enviar_string_storage(filename, socket_storage);
    
    // ✅ VERIFICAR DESALOJO ANTES DE ENVIAR TAG
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "TRUNCATE interrumpido antes de enviar tag");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // Enviar tag
    enviar_string_storage(tag, socket_storage);
    
    // ✅ VERIFICAR DESALOJO ANTES DE ENVIAR SIZE
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "TRUNCATE interrumpido antes de enviar size");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    uint32_t size_network = htonl(size);
    if (send(socket_storage, &size_network, sizeof(uint32_t), MSG_NOSIGNAL) != sizeof(uint32_t)) {
        // Verificar si fue por desalojo
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío size interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        
        log_error(logger, "Error enviando tamaño en TRUNCATE");
        goto cleanup;
    }
    
    // ✅ VERIFICAR DESALOJO ANTES DE RECIBIR RESPUESTA
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "TRUNCATE interrumpido antes de recibir respuesta");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    // Recibir respuesta con verificación de desalojo
    resultado = recibir_respuesta_storage_simple_interruptible(logger, socket_storage);
    
    // Manejar resultado
    if (operacion_interrumpida) {
        log_warning(logger, "TRUNCATE interrumpido por desalojo - Query %u", id);
        resultado = true; // Considerar éxito para continuar la query
    }
    else if (resultado) {
        log_info(logger, "TRUNCATE %s:%s exitoso", filename, tag);
    } else {
        log_error(logger, "Fallo TRUNCATE %s:%s", filename, tag);
        // NO enviar error al Master - TRUNCATE no es crítico
        log_warning(logger, "## Query %u: TRUNCATE falló, continuando query", id);
    }

cleanup:
    // ✅ VERIFICAR DESALOJO ANTES DE LIMPIAR
    pthread_mutex_lock(&worker_state->mutex);
    bool limpiar_rapido = worker_state->debe_desalojar;
    pthread_mutex_unlock(&worker_state->mutex);
    
    if (limpiar_rapido) {
        // Desalojo en progreso - liberar memoria rápidamente
        if (filename) free(filename);
        if (tag) free(tag);
        return true; // Salir limpiamente
    }
    
    // Limpieza normal y retraso
    if (filename) free(filename);
    if (tag) free(tag);
    
    // Pequeño retraso solo si no hay desalojo
    pthread_mutex_lock(&worker_state->mutex);
    bool hay_desalojo = worker_state->debe_desalojar;
    pthread_mutex_unlock(&worker_state->mutex);
    
    if (!hay_desalojo && !operacion_interrumpida) {
        usleep(50000);
    }
    
    // ✅ SIEMPRE RETORNAR TRUE PARA CONTINUAR LA QUERY
    // Incluso si TRUNCATE falló, continuamos con las siguientes instrucciones
    return true;
}

/*
static bool ejecutar_TRUNCATE(uint32_t id, char* file_tag, char* size_str) {
    int32_t size = (uint32_t)atoi(size_str);
    log_info(logger, "# Query %u: Ejecutar TRUNCATE %s %u", id, file_tag, size);

    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "TRUNCATE parseado: filename='%s', tag='%s', size=%u", filename, tag, size);

     enviar_pc_a_storage_interruptible(worker_state_get_pc(), socket_storage);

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
        return false;  // Retornar false en lugar de return sin valor
    }
    
    bool resultado = recibir_respuesta_storage_simple_interruptible(logger, socket_storage);
    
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
*/

bool ejecutar_WRITE_interruptible(uint32_t id, char* file_tag, char* direccion_str, char* contenido, uint32_t pc) {
    // Verificar desalojo antes de comenzar
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar || worker_state->cancelar_envios) {
        pthread_mutex_unlock(&worker_state->mutex);
        return true; // No es crítico, permitir continuar
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // Resto del código normal...
    return ejecutar_WRITE_mejorado(id, file_tag, direccion_str, contenido);
}

bool ejecutar_WRITE_mejorado(uint32_t id, char* file_tag, char* direccion_str, char* contenido)
{
    uint32_t offset = (uint32_t)atoi(direccion_str);
    uint32_t size_total = strlen(contenido);

    log_info(logger,
        "## Query %u: Ejecutar WRITE %s offset=%u size=%u contenido='%s'",
        id, file_tag, offset, size_total, contenido);

    // ✅ VERIFICACIÓN INICIAL DE DESALOJO
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "WRITE cancelado por desalojo - Query %u", id);
        return true; // No es error crítico
    }
    pthread_mutex_unlock(&worker_state->mutex);

    // DECLARAR VARIABLES
    char* filename = NULL;
    char* tag = NULL;
    bool operacion_interrumpida = false;

    // Parsear file_tag
    parse_file_tag(file_tag, &filename, &tag);

    // ✅ ENVIAR PC CON VERIFICACIÓN DE DESALOJO
    enviar_pc_a_storage_interruptible(worker_state_get_pc(), socket_storage);
    
    // ✅ VERIFICAR DESALOJO DESPUÉS DE ENVIAR PC
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "WRITE interrumpido después de enviar PC");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    uint32_t pagina_actual = offset / memoria->tam_pagina;
    uint32_t offset_pag = offset % memoria->tam_pagina;
    uint32_t bytes_restantes = size_total;
    const char* ptr_contenido = contenido;

    log_info(logger, "WRITE multipágina → pag_inicio=%u offset_pag=%u size_total=%u",
             pagina_actual, offset_pag, size_total);

    while (bytes_restantes > 0)
    {
        // ✅ VERIFICAR DESALOJO ANTES DE CADA PÁGINA
        pthread_mutex_lock(&worker_state->mutex);
        if (worker_state->debe_desalojar) {
            pthread_mutex_unlock(&worker_state->mutex);
            log_warning(logger, "WRITE interrumpido durante página %u", pagina_actual);
            operacion_interrumpida = true;
            break;
        }
        pthread_mutex_unlock(&worker_state->mutex);
        
        uint32_t pag = pagina_actual;

        // ===========================================
        //      CARGAR O SOLICITAR LA PÁGINA
        // ===========================================
        void* marco_ptr = memory_leer_interruptible(file_tag, pag);

        if (marco_ptr == NULL)
        {
            log_warning(logger,
                "WRITE: PAGE FAULT no resuelto en pag=%u → solicitando a Storage", pag);

            // ✅ VERIFICAR DESALOJO ANTES DE SOLICITAR PÁGINA
            pthread_mutex_lock(&worker_state->mutex);
            if (worker_state->debe_desalojar) {
                pthread_mutex_unlock(&worker_state->mutex);
                log_warning(logger, "WRITE interrumpido antes de solicitar página");
                operacion_interrumpida = true;
                break;
            }
            pthread_mutex_unlock(&worker_state->mutex);

            // Solicitamos la página pero no esperamos respuesta bloqueante
            // En su lugar, intentamos cargarla localmente
            t_buffer* buffer = NULL;
            
            // Solo intentar obtener del Storage si no hay desalojo
            pthread_mutex_lock(&worker_state->mutex);
            bool puede_solicitar = !worker_state->debe_desalojar;
            pthread_mutex_unlock(&worker_state->mutex);
            
            if (puede_solicitar) {
                buffer = storage_solicitar_pagina_interruptible(file_tag, pag);
            }
            
            if (buffer) {
                memory_cargar_pagina(file_tag, pag, buffer);
                free(buffer->stream);
                free(buffer);
            } else {
                // Si no se pudo obtener la página, crear una vacía
                log_warning(logger, "No se pudo obtener página %u, creando vacía", pag);
                
                // ✅ VERIFICAR DESALOJO ANTES DE CARGAR PÁGINA VACÍA
                pthread_mutex_lock(&worker_state->mutex);
                if (worker_state->debe_desalojar) {
                    pthread_mutex_unlock(&worker_state->mutex);
                    log_warning(logger, "WRITE interrumpido antes de cargar página vacía");
                    operacion_interrumpida = true;
                    break;
                }
                pthread_mutex_unlock(&worker_state->mutex);
                
                // Cargar página vacía
                t_buffer buffer_vacio;
                buffer_vacio.size = memoria->tam_pagina;
                buffer_vacio.stream = calloc(1, memoria->tam_pagina);
                if (buffer_vacio.stream) {
                    memory_cargar_pagina(file_tag, pag, &buffer_vacio);
                    free(buffer_vacio.stream);
                }
            }

            // ✅ VERIFICAR DESALOJO DESPUÉS DE CARGAR PÁGINA
            pthread_mutex_lock(&worker_state->mutex);
            if (worker_state->debe_desalojar) {
                pthread_mutex_unlock(&worker_state->mutex);
                log_warning(logger, "WRITE interrumpido después de cargar página");
                operacion_interrumpida = true;
                break;
            }
            pthread_mutex_unlock(&worker_state->mutex);

            marco_ptr = memory_leer_interruptible(file_tag, pag);
            if (marco_ptr == NULL) {
                log_error(logger,
                    "WRITE: No se pudo cargar la página %u del archivo %s", pag, file_tag);
                // NO ES CRÍTICO - CONTINUAR QUERY
                log_warning(logger, "## Query %u: WRITE falló en página %u, continuando query", id, pag);
                break;
            }
        }

        // ===========================================
        //      CALCULAR BYTES DISPONIBLES
        // ===========================================
        uint32_t bytes_disponibles = memoria->tam_pagina - offset_pag;
        uint32_t bytes_a_escribir =
            (bytes_restantes < bytes_disponibles) ? bytes_restantes : bytes_disponibles;

        log_info(logger,
            "WRITE página %u → offset_pag=%u | bytes=%u (restan=%u)",
            pag, offset_pag, bytes_a_escribir, bytes_restantes - bytes_a_escribir);

        // ✅ VERIFICAR DESALOJO ANTES DE ESCRIBIR
        pthread_mutex_lock(&worker_state->mutex);
        if (worker_state->debe_desalojar) {
            pthread_mutex_unlock(&worker_state->mutex);
            log_warning(logger, "WRITE interrumpido antes de escribir en página");
            operacion_interrumpida = true;
            break;
        }
        pthread_mutex_unlock(&worker_state->mutex);

        // ===========================================
        //      ESCRIBIR EN LA PÁGINA
        // ===========================================
        memcpy((char*)marco_ptr + offset_pag, ptr_contenido, bytes_a_escribir);

        // ✅ VERIFICAR DESALOJO ANTES DE ACTUALIZAR METADATA
        pthread_mutex_lock(&worker_state->mutex);
        if (worker_state->debe_desalojar) {
            pthread_mutex_unlock(&worker_state->mutex);
            log_warning(logger, "WRITE interrumpido antes de actualizar metadata");
            operacion_interrumpida = true;
            break;
        }
        pthread_mutex_unlock(&worker_state->mutex);

        // Marcar página como modificada
        t_pagina* p = memory_buscar_pagina(file_tag, pag);
        if (p) {
            p->modificada = true;
            p->usada = true;
            p->last_used = memory_timestamp();

            uint32_t direccion_fisica = p->marco * memoria->tam_pagina + offset_pag;
            char preview[17] = {0};
            size_t preview_len = (bytes_a_escribir < 16) ? bytes_a_escribir : 16;
            memcpy(preview, (char*)marco_ptr + offset_pag, preview_len);
            preview[16] = '\0';
            log_info(logger, "## Query %u: Acción: ESCRIBIR - Dirección Física: %u - Valor: '%s'",
                     id, direccion_fisica, preview);
        }

        // ===========================================
        //      AVANZAR AL SIGUIENTE FRAGMENTO
        // ===========================================
        bytes_restantes -= bytes_a_escribir;
        ptr_contenido += bytes_a_escribir;

        pagina_actual++;
        offset_pag = 0; // Para las siguientes páginas, empieza siempre en 0
    }

cleanup:
    // ✅ VERIFICAR DESALOJO ANTES DE LIMPIAR
    pthread_mutex_lock(&worker_state->mutex);
    bool limpiar_rapido = worker_state->debe_desalojar;
    pthread_mutex_unlock(&worker_state->mutex);
    
    if (limpiar_rapido) {
        // Desalojo en progreso - liberar memoria rápidamente
        if (filename) free(filename);
        if (tag) free(tag);
        log_warning(logger, "WRITE interrumpido por desalojo - Query %u", id);
        return true; // Salir limpiamente
    }
    
    // Limpieza normal
    if (filename) free(filename);
    if (tag) free(tag);

    if (operacion_interrumpida) {
        log_warning(logger, "WRITE interrumpido - Query %u (%u bytes escritos de %u)", 
                   id, size_total - bytes_restantes, size_total);
    } else if (bytes_restantes == 0) {
        log_info(logger, "WRITE %s COMPLETO en Memoria Interna (%u bytes totales escritos)",
                file_tag, size_total);
    } else {
        log_warning(logger, "WRITE %s INCOMPLETO - %u bytes escritos de %u",
                   file_tag, size_total - bytes_restantes, size_total);
        // NO ES CRÍTICO - CONTINUAR QUERY
        log_warning(logger, "## Query %u: WRITE incompleto, continuando query", id);
    }
    
    // ✅ SIEMPRE RETORNAR TRUE PARA CONTINUAR LA QUERY
    // Incluso si WRITE falló o fue incompleto, continuamos
    return true;
}

bool ejecutar_READ_interruptible(uint32_t id, char* file_tag, char* direccion_str, char* size_str, uint32_t pc) {
    // Verificar desalojo antes de comenzar
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar || worker_state->cancelar_envios) {
        pthread_mutex_unlock(&worker_state->mutex);
        return true; // No es crítico, permitir continuar
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // Resto del código normal...
    return ejecutar_READ(id, file_tag, direccion_str, size_str);
}


bool ejecutar_TAG_interruptible(uint32_t id, char* origen, char* destino, uint32_t pc) {
    // Verificar desalojo antes de comenzar
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar || worker_state->cancelar_envios) {
        pthread_mutex_unlock(&worker_state->mutex);
        return true; // No es crítico, permitir continuar
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // Resto del código normal...
    return ejecutar_TAG_mejorado(id, origen, destino);
}



static bool ejecutar_READ(uint32_t id, char* file_tag, char* direccion_str, char* size_str) {
    uint32_t direccion = (uint32_t)atoi(direccion_str);
    uint32_t size_solicitado = (uint32_t)atoi(size_str);

    // ✅ CHEQUEO AL INICIO
    if (worker_state_debe_desalojar()) {
        log_warning(logger, "Desalojo detectado al iniciar READ");
        return true; // No es crítico, permitir continuar
    }

    log_info(logger, "## Query %u: Ejecutar READ %s dir=%u size=%u (BLOCK_SIZE=%u)", 
             id, file_tag, direccion, size_solicitado, WORKER_BLOCK_SIZE);

    if (WORKER_BLOCK_SIZE == 0) {
        log_error(logger, "ERROR CRÍTICO: WORKER_BLOCK_SIZE es 0");
        enviar_error_a_master(id, "Error: tamaño de bloque no inicializado");
        return false; // Error crítico
    }

    enviar_pc_a_storage_interruptible(worker_state_get_pc(), socket_storage);
    usleep(50000);
    log_info(logger, "# Query %u: Ejecutar READ %s dir=%u size=%u (BLOCK_SIZE=%u)", 
             id, file_tag, direccion, size_solicitado, WORKER_BLOCK_SIZE);

    // INTENTAR LEER DESDE MEMORIA INTERNA
    uint32_t pagina = direccion / memoria->tam_pagina;
    uint32_t offset_pag = direccion % memoria->tam_pagina;

    log_info(logger, "READ → página=%u offset_pag=%u", pagina, offset_pag);

    void* marco_ptr = memory_leer_interruptible(file_tag, pagina);

    if (marco_ptr != NULL) {
        log_info(logger, "READ atendido por Memoria Interna (%s pag=%u)", file_tag, pagina);

        // Validar límites
        if (offset_pag + size_solicitado > memoria->tam_pagina) {
            log_info(logger,
                "READ interno supera límite de página: truncando lectura");
            size_solicitado = memoria->tam_pagina - offset_pag;
        }

        // Copiar datos al buffer
        char* buffer = malloc(size_solicitado + 1);
        memcpy(buffer, (char*)marco_ptr + offset_pag, size_solicitado);
        buffer[size_solicitado] = '\0';

        t_pagina* p = memory_buscar_pagina(file_tag, pagina);
        uint32_t direccion_fisica = p->marco * memoria->tam_pagina + offset_pag;

        char preview[17] = {0};
        size_t preview_len = (size_solicitado < 16) ? size_solicitado : 16;
        memcpy(preview, (char*)marco_ptr + offset_pag, preview_len);
        preview[16] = '\0';
        log_info(logger, "## Query %u: Acción: LEER - Dirección Física: %u - Valor: '%s'", id, direccion_fisica, preview);

        // Enviar datos al Master
        enviar_resultado_read_a_master(id, file_tag, buffer, size_solicitado);

        free(buffer);
        return true;
    }

    log_warning(logger, "READ no pudo realizarse en Memoria Interna → fallback a Storage");    

    enviar_pc_a_storage(worker_state_get_pc(), socket_storage);

    // CALCULAR BLOQUES CON BLOCK_SIZE=16
    uint32_t bloque_inicial = direccion / WORKER_BLOCK_SIZE;
    uint32_t offset_inicial = direccion % WORKER_BLOCK_SIZE;
    uint32_t direccion_final = direccion + size_solicitado - 1;
    uint32_t bloque_final = direccion_final / WORKER_BLOCK_SIZE;
    uint32_t total_bloques = bloque_final - bloque_inicial + 1;
    
    log_info(logger, "READ: dir=%u, size=%u -> bloques %u-%u (%u bloques), offset_inicial=%u", 
             direccion, size_solicitado, bloque_inicial, bloque_final, total_bloques, offset_inicial);

    char* buffer_completo = malloc(size_solicitado + 1);
    if (!buffer_completo) {
        log_error(logger, "Error al allocar buffer para READ");
        // NO ES CRÍTICO - CONTINUAR QUERY
        log_info(logger, "## Query %u: READ falló por falta de memoria, continuando query", id);
        return true;
    }
    memset(buffer_completo, 0, size_solicitado + 1);

    uint32_t total_bytes_leidos = 0;
    uint32_t bytes_restantes = size_solicitado;

    bool lectura_exitosa = true;

    // LEER CADA BLOQUE REQUERIDO
    for (uint32_t bloque_actual = bloque_inicial; 
         bloque_actual <= bloque_final && bytes_restantes > 0; 
         bloque_actual++) {

        // ✅✅✅ CHEQUEO ANTES DE CADA BLOQUE (CRÍTICO)
        if (worker_state_debe_desalojar()) {
            log_warning(logger, "⚠️ DESALOJO DETECTADO durante READ - Query %u (bloque %u/%u)", 
                       id, bloque_actual - bloque_inicial + 1, 
                       bloque_final - bloque_inicial + 1);
            
            // Enviar resultado parcial o vacío
            enviar_resultado_read_a_master(id, file_tag, buffer_completo, total_bytes_leidos);
            
            free(buffer_completo);
            return true; // ← SALIR INMEDIATAMENTE
        }
        
        uint32_t offset_en_bloque = (bloque_actual == bloque_inicial) ? offset_inicial : 0;
        uint32_t bytes_posibles_en_bloque = WORKER_BLOCK_SIZE - offset_en_bloque;
        uint32_t bytes_a_leer_de_bloque = (bytes_restantes < bytes_posibles_en_bloque) ? 
                                         bytes_restantes : bytes_posibles_en_bloque;

        // Solicitar bloque al Storage
        int cod_op = OP_READ;
        int cod_op_network = htonl(cod_op);
        
        if (send(socket_storage, &cod_op_network, sizeof(int), MSG_NOSIGNAL) <= 0) {
            log_error(logger, "Error al enviar OP_READ al Storage");
            // NO ES CRÍTICO - CONTINUAR
            log_warning(logger, "## Query %u: Error de comunicación en READ, continuando query", id);
            lectura_exitosa = false;
            break;
        }

        // Enviar file_tag
        uint32_t tam_file_tag = strlen(file_tag) + 1;
        uint32_t tam_file_tag_network = htonl(tam_file_tag);
        
        if (send(socket_storage, &tam_file_tag_network, sizeof(uint32_t), MSG_NOSIGNAL) <= 0 ||
            send(socket_storage, file_tag, tam_file_tag, MSG_NOSIGNAL) <= 0) {
            log_error(logger, "Error al enviar file_tag al Storage");
            // NO ES CRÍTICO - CONTINUAR
            lectura_exitosa = false;
            break;
        }

        // Enviar número de bloque
        uint32_t bloque_network = htonl(bloque_actual);
        if (send(socket_storage, &bloque_network, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
            log_error(logger, "Error al enviar número de bloque al Storage");
            // NO ES CRÍTICO - CONTINUAR
            lectura_exitosa = false;
            break;
        }

        // ✅ CHEQUEO ANTES DE RECV BLOQUEANTE
        if (worker_state_debe_desalojar()) {
            log_warning(logger, "⚠️ Desalojo detectado antes de recibir bloque %u", bloque_actual);
            enviar_resultado_read_a_master(id, file_tag, buffer_completo, total_bytes_leidos);
            free(buffer_completo);
            return true;
        }

        log_info(logger, "Solicitado bloque %u para %s", bloque_actual, file_tag);

        // Recibir bloque del Storage
        t_buffer* bloque_buffer = recibir_pagina_storage(logger, socket_storage);
        
        if (!bloque_buffer) {
            log_error(logger, "Error al recibir bloque %u del Storage", bloque_actual);
            // NO ES CRÍTICO - CONTINUAR QUERY
            log_warning(logger, "## Query %u: Bloque %u no disponible, continuando query", id, bloque_actual);
            lectura_exitosa = false;
            break;
        }

        log_info(logger, "Bloque %u recibido - %u bytes", bloque_actual, bloque_buffer->size);

        // ✅ CHEQUEO DESPUÉS DE RECV
        if (worker_state_debe_desalojar()) {
            log_warning(logger, "⚠️ Desalojo detectado después de recibir bloque %u", bloque_actual);
            free(bloque_buffer->stream);
            free(bloque_buffer);
            enviar_resultado_read_a_master(id, file_tag, buffer_completo, total_bytes_leidos);
            free(buffer_completo);
            return true;
        }

        // VERIFICAR SI EL STORAGE ENVIÓ UN ERROR
        if (bloque_buffer->size == 0 || bloque_buffer->stream == NULL) {
            log_warning(logger, "## Query %u: Bloque %u vacío o error del Storage", id, bloque_actual);
            free(bloque_buffer->stream);
            free(bloque_buffer);
            lectura_exitosa = false;
            break;
        }

        // Validar offset dentro del bloque
        if (offset_en_bloque >= bloque_buffer->size) {
            log_error(logger, "ERROR: offset=%u >= tamaño_bloque=%u", 
                     offset_en_bloque, bloque_buffer->size);
            free(bloque_buffer->stream);
            free(bloque_buffer);
            // NO ES CRÍTICO - CONTINUAR QUERY
            log_info(logger, "## Query %u: Offset fuera de rango en READ, continuando query", id);
            lectura_exitosa = false;
            break;
        }

        // Calcular bytes disponibles desde el offset
        uint32_t bytes_disponibles = bloque_buffer->size - offset_en_bloque;
        uint32_t bytes_a_copiar = (bytes_disponibles < bytes_a_leer_de_bloque) ? 
                                 bytes_disponibles : bytes_a_leer_de_bloque;

        if (bytes_a_copiar == 0) {
            log_warning(logger, "No hay bytes para copiar del bloque %u", bloque_actual);
            free(bloque_buffer->stream);
            free(bloque_buffer);
            continue;
        }

        // Copiar datos al buffer completo
        memcpy(buffer_completo + total_bytes_leidos, 
               (char*)bloque_buffer->stream + offset_en_bloque, 
               bytes_a_copiar);
        
        total_bytes_leidos += bytes_a_copiar;
        bytes_restantes -= bytes_a_copiar;
        
        log_info(logger, "Copiados %u bytes desde bloque %u -> total_leidos=%u", 
                 bytes_a_copiar, bloque_actual, total_bytes_leidos);

        free(bloque_buffer->stream);
        free(bloque_buffer);
    }

    // ✅ CHEQUEO FINAL ANTES DE ENVIAR RESULTADO
    if (worker_state_debe_desalojar()) {
        log_warning(logger, "⚠️ Desalojo detectado al finalizar READ");
        free(buffer_completo);
        return true; // Salir sin enviar resultado
    }

    // ✅ CHEQUEO CRÍTICO: ANTES de enviar resultado
    pthread_mutex_lock(&worker_state->mutex);
    bool cancelar_envio = worker_state->cancelar_envios || worker_state->debe_desalojar;
    pthread_mutex_unlock(&worker_state->mutex);
    
    if (cancelar_envio) {
        log_warning(logger, "⚠️ READ cancelado por desalojo - Query %u", id);
        if (buffer_completo) free(buffer_completo);
        return true; // No es error crítico
    }

    // MANEJAR RESULTADO DE LA LECTURA
    if (lectura_exitosa && total_bytes_leidos > 0) {
        if (total_bytes_leidos < size_solicitado) {
            log_info(logger, "READ incompleto: solicitados=%u, leídos=%u", 
                       size_solicitado, total_bytes_leidos);
        } else {
            log_info(logger, "READ completado exitosamente: %u bytes leídos", total_bytes_leidos);
        }

        buffer_completo[total_bytes_leidos] = '\0';
        
        // Log de contenido leído
        log_info(logger, "Datos leídos (primeros %u bytes): '%s'", 
                 (total_bytes_leidos < 64 ? total_bytes_leidos : 64), buffer_completo);
        
        // Enviar resultado al Master
        enviar_resultado_read_a_master(id, file_tag, buffer_completo, total_bytes_leidos);
        
    } else {
        log_warning(logger, "## Query %u: READ no pudo completarse para %s", id, file_tag);
        
        // ENVIAR RESULTADO VACÍO AL MASTER EN LUGAR DE ERROR
        char* resultado_vacio = malloc(1);
        resultado_vacio[0] = '\0';
        enviar_resultado_read_a_master(id, file_tag, resultado_vacio, 0);
        free(resultado_vacio);
    }
    
    free(buffer_completo);

    // CHEQUEO ADICIONAL durante operaciones largas
    if (worker_state_debe_desalojar()) {
        log_warning(logger, "Desalojo detectado durante READ");
        return true; // Permitir finalización segura
    }
    
    // SIEMPRE RETORNAR TRUE PARA CONTINUAR LA QUERY
    // Incluso si READ falló, continuamos con las siguientes instrucciones
    return true;
}


bool ejecutar_FLUSH_interruptible(uint32_t id, char* file_tag, uint32_t pc) {
    // Verificar desalojo antes de comenzar
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar || worker_state->cancelar_envios) {
        pthread_mutex_unlock(&worker_state->mutex);
        return true; // No es crítico, permitir continuar
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // Resto del código normal...
    return ejecutar_FLUSH_mejorado(id, file_tag);
}

bool ejecutar_FLUSH_mejorado(uint32_t id, char* file_tag) {
    log_info(logger, "## Query %u: Ejecutar FLUSH %s", id, file_tag);

    // ✅ VERIFICACIÓN INICIAL DE DESALOJO
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "FLUSH cancelado por desalojo - Query %u", id);
        return true; // No es error crítico
    }
    pthread_mutex_unlock(&worker_state->mutex);

    // DECLARAR VARIABLES
    char* filename = NULL;
    char* tag = NULL;
    bool resultado = false;
    bool operacion_interrumpida = false;

    // Parsear file_tag
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "FLUSH parseado: filename='%s', tag='%s'", filename, tag);

    // ✅ ENVIAR PC CON VERIFICACIÓN DE DESALOJO
    enviar_pc_a_storage_interruptible(worker_state_get_pc(), socket_storage);

    // ✅ VERIFICAR DESALOJO ANTES DE FLUSH EN MEMORIA
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "FLUSH interrumpido antes de flush en memoria");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    // FLUSH EN MEMORIA INTERNA: ENVIAR PÁGINAS MODIFICADAS A STORAGE
    if (!flush_paginas_modificadas_en_memoria_interruptible(file_tag)) {
        log_warning(logger, "FLUSH: hubo errores persistiendo páginas modificadas de %s", file_tag);
    }

    // ✅ VERIFICAR DESALOJO ANTES DE ENVIAR AL STORAGE
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "FLUSH interrumpido antes de enviar al Storage");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    // Enviar código de operación
    int cod_op = htonl(OP_FLUSH);
    if (send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL) <= 0) {
        // Verificar si fue por desalojo
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío OP_FLUSH interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        
        log_error(logger, "Error al enviar OP_FLUSH");
        goto cleanup;
    }

    log_info(logger, "Enviando FLUSH para %s:%s al Storage", filename, tag);
    
    // ✅ ENVIAR FILENAME CON VERIFICACIÓN DE DESALOJO
    if (!enviar_string_storage_interruptible(filename, socket_storage)) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío filename interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        goto cleanup;
    }
    
    // ✅ ENVIAR TAG CON VERIFICACIÓN DE DESALOJO
    if (!enviar_string_storage_interruptible(tag, socket_storage)) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío tag interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        goto cleanup;
    }

    // ✅ VERIFICAR DESALOJO ANTES DE ESPERAR
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "FLUSH interrumpido antes de esperar procesamiento");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    // Esperar un momento para que el Storage procese (con verificación de desalojo)
    for (int i = 0; i < 10; i++) { // 10 iteraciones de 10ms = 100ms total
        pthread_mutex_lock(&worker_state->mutex);
        if (worker_state->debe_desalojar) {
            pthread_mutex_unlock(&worker_state->mutex);
            log_warning(logger, "FLUSH interrumpido durante espera");
            operacion_interrumpida = true;
            goto cleanup;
        }
        pthread_mutex_unlock(&worker_state->mutex);
        usleep(10000); // 10ms
    }
    
    // ✅ VERIFICAR DESALOJO ANTES DE RECIBIR RESPUESTA
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "FLUSH interrumpido antes de recibir respuesta");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    // Recibir respuesta con verificación de desalojo
    resultado = recibir_respuesta_storage_simple_interruptible(logger, socket_storage);
    
    // Manejar resultado
    if (operacion_interrumpida) {
        log_warning(logger, "FLUSH interrumpido por desalojo - Query %u", id);
        resultado = true; // Considerar éxito para continuar la query
    }
    else if (resultado) {
        log_info(logger, "FLUSH %s:%s exitoso", filename, tag);
    } else {
        log_error(logger, "Fallo FLUSH %s:%s", filename, tag);
        // NO ES CRÍTICO - CONTINUAR QUERY
        log_warning(logger, "## Query %u: FLUSH falló, continuando query", id);
    }

cleanup:
    // ✅ VERIFICAR DESALOJO ANTES DE LIMPIAR
    pthread_mutex_lock(&worker_state->mutex);
    bool limpiar_rapido = worker_state->debe_desalojar;
    pthread_mutex_unlock(&worker_state->mutex);
    
    if (limpiar_rapido) {
        // Desalojo en progreso - liberar memoria rápidamente
        if (filename) free(filename);
        if (tag) free(tag);
        return true; // Salir limpiamente
    }
    
    // Limpieza normal
    if (filename) free(filename);
    if (tag) free(tag);
    
    // ✅ SIEMPRE RETORNAR TRUE PARA CONTINUAR LA QUERY
    // Incluso si FLUSH falló, continuamos con las siguientes instrucciones
    return true;
}

static bool ejecutar_COMMIT(uint32_t id, char* file_tag) {
    log_info(logger, "# Query %u: Ejecutar COMMIT %s", id, file_tag);

    // Parsear file_tag en filename y tag
    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "COMMIT parseado: filename='%s', tag='%s'", filename, tag);

    // ENVIAR PC
    enviar_pc_a_storage_interruptible(worker_state_get_pc(), socket_storage);

    // Asegurar persistencia de páginas modificadas antes del COMMIT
    if (!flush_paginas_modificadas_en_memoria(file_tag)) {
        log_warning(logger, "COMMIT: hubo errores persistiendo páginas modificadas de %s antes del commit", file_tag);
    }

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
    
    bool resultado = recibir_respuesta_storage_simple_interruptible(logger, socket_storage);
    
    if (resultado) {
        log_info(logger, "COMMIT %s:%s exitoso", filename, tag);
    } else {
        log_error(logger, "Fallo COMMIT %s:%s", filename, tag);
    }
    
    free(filename);
    free(tag);
    return resultado;
}


bool ejecutar_TAG_mejorado(uint32_t id, char* origen, char* destino) {
    log_info(logger, "## Query %u: Ejecutar TAG %s -> %s", id, origen, destino);

    // ✅ VERIFICACIÓN INICIAL DE DESALOJO
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "TAG cancelado por desalojo - Query %u", id);
        return true; // No es error crítico
    }
    pthread_mutex_unlock(&worker_state->mutex);

    // DECLARAR TODAS LAS VARIABLES AL INICIO
    char* filename_origen = NULL;
    char* source_tag = NULL;
    char* filename_destino = NULL;
    char* dest_tag = NULL;
    char* origen_completo = NULL;
    char* destino_completo = NULL;
    bool resultado = false;
    bool operacion_interrumpida = false;

    // Parsear origen
    char* separador = strchr(origen, ':');
    if (separador) {
        *separador = '\0';
        filename_origen = strdup(origen);
        source_tag = strdup(separador + 1);
        *separador = ':';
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
        *separador = ':';
    } else {
        filename_destino = strdup(filename_origen);
        dest_tag = strdup(destino);
    }
    
    // Verificar que coincidan los filenames
    if (strcmp(filename_origen, filename_destino) != 0) {
        log_error(logger, "TAG: No se permite copia entre archivos diferentes");
        goto cleanup;
    }
    
    // Construir strings completos formato filename:tag
    origen_completo = malloc(strlen(filename_origen) + strlen(source_tag) + 2);
    if (!origen_completo) {
        log_error(logger, "Error al allocar origen_completo");
        goto cleanup;
    }
    sprintf(origen_completo, "%s:%s", filename_origen, source_tag);
    
    destino_completo = malloc(strlen(filename_destino) + strlen(dest_tag) + 2);
    if (!destino_completo) {
        log_error(logger, "Error al allocar destino_completo");
        goto cleanup;
    }
    sprintf(destino_completo, "%s:%s", filename_destino, dest_tag);
    
    log_info(logger, "TAG parseado: %s -> %s", origen_completo, destino_completo);

    // ✅ ENVIAR PC CON VERIFICACIÓN DE DESALOJO
    enviar_pc_a_storage_interruptible(worker_state_get_pc(), socket_storage);

    // ✅ VERIFICAR DESALOJO ANTES DE FLUSH
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "TAG interrumpido antes de flush");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    // Asegurar que el tag origen esté persistido
    if (!flush_paginas_modificadas_en_memoria(origen_completo)) {
        log_warning(logger, "TAG: hubo errores persistiendo páginas modificadas de %s", origen_completo);
    }

    // ✅ VERIFICAR DESALOJO ANTES DE ENVIAR AL STORAGE
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "TAG interrumpido antes de enviar al Storage");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    // Enviar código de operación
    int cod_op = htonl(OP_TAG);
    if (send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL) <= 0) {
        // Verificar si fue por desalojo
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío OP_TAG interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        
        log_error(logger, "TAG: Error al enviar código de operación");
        goto cleanup;
    }
    
    // ✅ VERIFICAR DESALOJO ANTES DE CADA ENVÍO
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "TAG interrumpido antes de enviar origen");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // Enviar origen completo (filename:tag)
    uint32_t tam_origen = strlen(origen_completo) + 1;
    uint32_t tam_origen_network = htonl(tam_origen);
    
    if (send(socket_storage, &tam_origen_network, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío tamaño origen interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        
        log_error(logger, "TAG: Error al enviar tamaño origen");
        goto cleanup;
    }
    
    if (send(socket_storage, origen_completo, tam_origen, MSG_NOSIGNAL) <= 0) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío origen interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        
        log_error(logger, "TAG: Error al enviar origen");
        goto cleanup;
    }

    // ✅ VERIFICAR DESALOJO ANTES DE ENVIAR DESTINO
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "TAG interrumpido antes de enviar destino");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);
    
    // Enviar destino completo (filename:tag)
    uint32_t tam_destino = strlen(destino_completo) + 1;
    uint32_t tam_destino_network = htonl(tam_destino);
    
    if (send(socket_storage, &tam_destino_network, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío tamaño destino interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        
        log_error(logger, "TAG: Error al enviar tamaño destino");
        goto cleanup;
    }
    
    if (send(socket_storage, destino_completo, tam_destino, MSG_NOSIGNAL) <= 0) {
        pthread_mutex_lock(&worker_state->mutex);
        bool desalojo = worker_state->debe_desalojar;
        pthread_mutex_unlock(&worker_state->mutex);
        
        if (desalojo) {
            log_warning(logger, "⚠️ Envío destino interrumpido por desalojo");
            operacion_interrumpida = true;
            goto cleanup;
        }
        
        log_error(logger, "TAG: Error al enviar destino");
        goto cleanup;
    }

    // ✅ VERIFICAR DESALOJO ANTES DE RECIBIR RESPUESTA
    pthread_mutex_lock(&worker_state->mutex);
    if (worker_state->debe_desalojar) {
        pthread_mutex_unlock(&worker_state->mutex);
        log_warning(logger, "TAG interrumpido antes de recibir respuesta");
        operacion_interrumpida = true;
        goto cleanup;
    }
    pthread_mutex_unlock(&worker_state->mutex);

    // Recibir respuesta con verificación de desalojo
    resultado = recibir_respuesta_storage_simple_interruptible(logger, socket_storage);
    
    // Si la operación fue interrumpida por desalojo
    if (operacion_interrumpida) {
        log_warning(logger, "TAG interrumpido por desalojo - Query %u", id);
        resultado = true; // Considerar éxito para continuar la query
    }
    else if (resultado) {
        log_info(logger, "TAG %s -> %s exitoso", origen_completo, destino_completo);
    } else {
        log_error(logger, "Fallo TAG %s -> %s", origen_completo, destino_completo);
        // NO enviar error al Master - TAG no es crítico
        log_warning(logger, "## Query %u: TAG falló, continuando query", id);
    }

cleanup:
    // ✅ VERIFICAR DESALOJO ANTES DE LIMPIAR
    pthread_mutex_lock(&worker_state->mutex);
    bool limpiar_rapido = worker_state->debe_desalojar;
    pthread_mutex_unlock(&worker_state->mutex);
    
    if (limpiar_rapido) {
        // Desalojo en progreso - liberar memoria rápidamente
        if (filename_origen) free(filename_origen);
        if (source_tag) free(source_tag);
        if (filename_destino) free(filename_destino);
        if (dest_tag) free(dest_tag);
        if (origen_completo) free(origen_completo);
        if (destino_completo) free(destino_completo);
        return true; // Salir limpiamente
    }
    
    // Limpieza normal
    if (filename_origen) free(filename_origen);
    if (source_tag) free(source_tag);
    if (filename_destino) free(filename_destino);
    if (dest_tag) free(dest_tag);
    if (origen_completo) free(origen_completo);
    if (destino_completo) free(destino_completo);
    
    // ✅ SIEMPRE RETORNAR TRUE PARA CONTINUAR LA QUERY
    // Incluso si TAG falló, continuamos con las siguientes instrucciones
    return true;
}


/*
static bool ejecutar_TAG(uint32_t id, char* origen, char* destino) {
    log_info(logger, "# Query %u: Ejecutar TAG %s -> %s", id, origen, destino);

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

     enviar_pc_a_storage_interruptible(worker_state_get_pc(), socket_storage);

    // Asegurar que el tag origen esté persistido antes de pedirle al Storage que lo copie
    if (!flush_paginas_modificadas_en_memoria(origen_completo)) {
        log_warning(logger, "TAG: hubo errores persistiendo páginas modificadas de %s antes de TAG", origen_completo);
    }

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

    resultado = recibir_respuesta_storage_simple_interruptible(logger, socket_storage);
    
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
*/


bool ejecutar_TRUNCATE(uint32_t id, char* file_tag, char* size_str) {
    int32_t size = (uint32_t)atoi(size_str);
    log_info(logger, "# Query %u: Ejecutar TRUNCATE %s %u", id, file_tag, size);

    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "TRUNCATE parseado: filename='%s', tag='%s', size=%u", filename, tag, size);

     enviar_pc_a_storage_interruptible(current_pc, socket_storage);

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
        return false;  // Retornar false en lugar de return sin valor
    }
    
    bool resultado = recibir_respuesta_storage_simple_interruptible(logger, socket_storage);
    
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


static bool ejecutar_DELETE(uint32_t id, char* file_tag) {
    log_info(logger, "# Query %u: Ejecutar DELETE %s", id, file_tag);

    // DECLARAR VARIABLES
    char* filename = NULL;
    char* tag = NULL;
    bool resultado = false;

    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "DELETE parseado: filename='%s', tag='%s'", filename, tag);

     enviar_pc_a_storage_interruptible(worker_state_get_pc(), socket_storage);

    int cod_op = htonl(OP_DELETE);
    send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL);

    log_info(logger, "Enviando DELETE para %s:%s al Storage", filename, tag);
    
    enviar_string_storage(file_tag, socket_storage);

    resultado = recibir_respuesta_storage_simple_interruptible(logger, socket_storage);
    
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


bool ejecutar_END(uint32_t id) {
    log_info(logger, "# Query %u: Ejecutar END (finalizar query)", id);

    // Evitar enviar END dos veces para la misma query (ej: END en archivo + END al finalizar loop)
    static uint32_t last_end_query_id = UINT32_MAX;
    if (last_end_query_id == id) {
        log_warning(logger, "## Query %u: END ya ejecutado previamente, se omite re-envío", id);
        return true;
    }
    last_end_query_id = id;

    // ✅ VERIFICAR ANTES DE ENVIAR
    pthread_mutex_lock(&worker_state->mutex);
    bool puede_enviar = !worker_state->desalojo_en_progreso && 
                       !worker_state->master_esperando_contexto &&
                       !worker_state->cancelar_envios;
    pthread_mutex_unlock(&worker_state->mutex);
    
    if (!puede_enviar) {
        log_warning(logger, "END no enviado - Query %u desalojada", id);
        return true;
    }

    // Enviar END al Master
    op_code cod_op = END;
    ssize_t bytes_sent = send(socket_master, &cod_op, sizeof(op_code), MSG_NOSIGNAL);
    

    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar END al Master");
        return false;
    }
    
    log_info(logger, "END enviado al Master para Query %u (PC: %u)", 
             id, worker_state_get_pc());

    // Informar al Storage
    if (socket_storage != -1) {
        int cod_op_storage = htonl(OP_END);
        send(socket_storage, &cod_op_storage, sizeof(int), MSG_NOSIGNAL);
        
        if (bytes_sent <= 0) {
            log_warning(logger, "Error al enviar OP_END al Storage");
        } else {
            // Enviar ID del worker al Storage
            uint32_t tam_id = strlen(WORKER_ID) + 1;
            uint32_t tam_id_network = htonl(tam_id);
            send(socket_storage, &tam_id_network, sizeof(uint32_t), MSG_NOSIGNAL);
            send(socket_storage, WORKER_ID, tam_id, MSG_NOSIGNAL);
            
            log_info(logger, "OP_END (209) enviado al Storage para worker %s", WORKER_ID);

            // Consumir confirmación del Storage para no dejar basura en el socket
            if (!recibir_respuesta_storage_simple_interruptible(logger, socket_storage)) {
                log_warning(logger, "Storage devolvió error/inesperado al confirmar OP_END");
            }
        }
    }

    log_info(logger, "## Query %u finalizada correctamente con END (PC final: %u)", id, current_pc);
    
    // NO RESETEAR current_pc aquí - se hace en ejecutar_query
    
    return true;
}
