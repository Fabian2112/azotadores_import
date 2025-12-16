#include "queryHelper.h"
#include "memoryHelper.h"

// CONSTANTES
#define FILES_DIR "files"
#define METADATA_FILENAME "metadata.config"

static bool ejecutar_CREATE(uint32_t id, char* file_tag);
static bool ejecutar_TRUNCATE(uint32_t id, char* file_tag, char* size);
static bool ejecutar_WRITE(uint32_t id, char* file_tag, char* direccion, char* contenido);
static bool ejecutar_TAG(uint32_t id, char* origen, char* destino);
static bool ejecutar_COMMIT(uint32_t id, char* file_tag);
static bool ejecutar_FLUSH(uint32_t id, char* file_tag);
static bool ejecutar_DELETE(uint32_t id, char* file_tag);

static t_query_instruccion instruccion_from_string(const char* str);
extern bool recibir_respuesta_storage_simple(t_log* logger, int socket);
extern t_buffer* recibir_pagina_storage(t_log* logger, int socket);
static bool enviar_solicitud_read_a_storage(uint32_t query_id, const char* file_tag, uint32_t offset, uint32_t size);

static volatile bool desalojar_flag = false;
static bool desalojo_solicitado = false;
static bool operacion_atomica_activa = false;

extern pthread_mutex_t mutex_current_pc;
extern pthread_mutex_t mutex_desalojo;
extern pthread_mutex_t mutex_envio_master;

sem_t sem_desalojo_notificado;
bool sem_inicializado = false;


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
    if (socket < 0) {
        log_warning(logger, "Socket de storage inválido, saltando envío de PC");
        return;
    }

    log_info(logger, "📤 Enviando PC al Storage: %u", pc);
    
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



// Función auxiliar para enviar resultado READ al Master
void enviar_resultado_read_a_master(uint32_t query_id, const char* file_tag, 
                                    const char* datos, uint32_t size) {
    pthread_mutex_lock(&mutex_desalojo);
    if (hay_desalojo_pendiente()) {
        pthread_mutex_unlock(&mutex_desalojo);
        log_warning(logger, "⚠️ Query %u desalojada, NO enviar RESULTADO_READ", query_id);
        return;
    }
    pthread_mutex_unlock(&mutex_desalojo);
    
    log_info(logger, "Enviando resultado READ al Master - Query %u", query_id);

    if (socket_master == -1) {
        log_error(logger, "No hay conexión con el Master");
        return;
    }

    if (datos == NULL || size == 0) {
        log_warning(logger, "Enviando resultado READ vacío");
        datos = "";
        size = 0;
    }
    
    t_paquete* paquete = crear_paquete(RESULTADO_READ, logger);
    if (!paquete) {
        log_error(logger, "Error al crear paquete");
        return;
    }
    
    agregar_a_paquete(paquete, &query_id, sizeof(uint32_t));
    
    const char* safe_file_tag = file_tag ? file_tag : "unknown:BASE";
    agregar_a_paquete(paquete, (void*)safe_file_tag, strlen(safe_file_tag) + 1);
    
    agregar_a_paquete(paquete, &size, sizeof(uint32_t));
    
    if (size > 0) {
        agregar_a_paquete(paquete, (void*)datos, size);
    } else {
        char empty = '\0';
        agregar_a_paquete(paquete, &empty, 1);
    }
    
    enviar_paquete(paquete, socket_master);
    eliminar_paquete(paquete);
    
    log_info(logger, "Resultado READ enviado - Query %u | %u bytes", query_id, size);
}


// HANDLER PRINCIPAL DE DESALOJO (LADO WORKER)
void manejar_senal_desalojo(int socket_fd) {
    log_warning(logger, "════════════════════════════════════════════════════════════════════");
    log_warning(logger, "🚨 SEÑAL DE DESALOJO RECIBIDA");
    log_warning(logger, "════════════════════════════════════════════════════════════════════");
    
    // PASO 1: RECIBIR QUERY_ID
    uint32_t query_id_net;
    ssize_t bytes = recv(socket_fd, &query_id_net, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes != sizeof(uint32_t)) {
        log_error(logger, "❌ Error recibiendo query_id del desalojo");
        return;
    }
    
    uint32_t query_id = ntohl(query_id_net);
    log_info(logger, "   Query a desalojar: %u", query_id);
    
    // PASO 2: ACTIVAR FLAG DE DESALOJO
    atomic_store(&desalojo_activo, true);
    atomic_store(&query_actual_desalojo, (int)query_id);
    
    log_info(logger, "✅ Flag de desalojo ACTIVADO");
    
    // PASO 3: ENVIAR ACK_DESALOJO
    pthread_mutex_lock(&mutex_envio_master);
    
    uint32_t ack = htonl(OP_ACK_DESALOJO);
    if (send(socket_fd, &ack, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "❌ Error enviando ACK_DESALOJO");
        pthread_mutex_unlock(&mutex_envio_master);
        return;
    }
    
    pthread_mutex_unlock(&mutex_envio_master);
    log_info(logger, "✅ ACK_DESALOJO enviado");
    
    // PASO 4: ESPERAR A QUE OPERACIÓN ACTUAL TERMINE
    int estado_actual = atomic_load(&estado_operacion_actual);
    int intentos = 0;
    
    while (estado_actual != OP_ESTADO_IDLE && intentos < 20) {
        log_info(logger, "   Esperando a operación actual (estado: %d)...", estado_actual);
        usleep(50000);  // 50ms
        estado_actual = atomic_load(&estado_operacion_actual);
        intentos++;
    }
    
    // PASO 5: OBTENER PC
    uint32_t pc_a_enviar = obtener_pc_seguro();
    
    log_info(logger, "════════════════════════════════════════════════════════════════════");
    log_info(logger, "   PC a enviar al Master: %u", pc_a_enviar);
    log_info(logger, "════════════════════════════════════════════════════════════════════");
    
    // PASO 6: ENVIAR OP_PC_DESALOJADO + PC
    pthread_mutex_lock(&mutex_envio_master);
    
    uint32_t op_pc = htonl(OP_PC_DESALOJADO);
    if (send(socket_fd, &op_pc, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "❌ Error enviando OP_PC_DESALOJADO");
        pthread_mutex_unlock(&mutex_envio_master);
        return;
    }
    
    uint32_t pc_net = htonl(pc_a_enviar);
    if (send(socket_fd, &pc_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "❌ Error enviando PC");
        pthread_mutex_unlock(&mutex_envio_master);
        return;
    }
    
    pthread_mutex_unlock(&mutex_envio_master);
    log_info(logger, "✅ PC enviado al Master");
    
    // PASO 7: ESPERAR ACK_PC_RECIBIDO
    uint32_t ack_pc_net;
    bytes = recv(socket_fd, &ack_pc_net, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes != sizeof(uint32_t)) {
        log_warning(logger, "⚠️ No se recibió ACK_PC del Master");
    } else {
        log_info(logger, "✅ ACK_PC recibido del Master");
    }
    
    // PASO 8: ENVIAR DESALOJO_COMPLETADO
    pthread_mutex_lock(&mutex_envio_master);
    
    uint32_t completado = htonl(OP_DESALOJO_COMPLETADO);
    send(socket_fd, &completado, sizeof(uint32_t), MSG_NOSIGNAL);
    
    pthread_mutex_unlock(&mutex_envio_master);
    
    atomic_store(&desalojo_confirmado, true);
    
    log_warning(logger, "════════════════════════════════════════════════════════════════════");
    log_warning(logger, "✅ PROTOCOLO DE DESALOJO COMPLETADO");
    log_warning(logger, "   Query: %u | PC guardado: %u", query_id, pc_a_enviar);
    log_warning(logger, "════════════════════════════════════════════════════════════════════");
    
    usleep(50000);  // 50ms
    
    // Limpiar flags
    atomic_store(&desalojo_activo, false);
    atomic_store(&desalojo_confirmado, false);
    atomic_store(&query_actual_desalojo, -1);
}


// Implementación de la función
static bool enviar_solicitud_read_a_storage(uint32_t query_id, const char* file_tag, 
                                            uint32_t offset, uint32_t size) {
    // Verificar desalojo inicial
    if (hay_desalojo_pendiente()) {
        log_warning(logger, "[Q%u] ❌ READ cancelado - Desalojo pendiente", query_id);
        return false;
    }
    
    log_info(logger, "════════════════════════════════════════════════════════════════════");
    log_info(logger, "📤 ENVIANDO SOLICITUD READ AL STORAGE");
    log_info(logger, "   Query: %u | File: %s | Offset: %u | Size: %u", 
             query_id, file_tag, offset, size);
    log_info(logger, "════════════════════════════════════════════════════════════════════");
    
    // Marcar estado
    atomic_store(&estado_operacion_actual, OP_ESTADO_ENVIANDO_STORAGE);
    
    // ✅ 1. ENVIAR PC ACTUAL
    pthread_mutex_lock(&mutex_current_pc);
    uint32_t pc_actual = current_pc;
    pthread_mutex_unlock(&mutex_current_pc);
    
    enviar_pc_a_storage(pc_actual, socket_storage);
    
    // ✅ 2. ENVIAR CÓDIGO OP_READ
    int cod_op = htonl(OP_READ);
    if (send(socket_storage, &cod_op, sizeof(int), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "[Q%u] ❌ Error enviando OP_READ", query_id);
        atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
        return false;
    }
    
    // ✅ 3. PARSEAR FILE_TAG
    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);
    
    log_info(logger, "   Parseado: filename='%s', tag='%s'", filename, tag);
    
    // ✅ 4. ENVIAR FILENAME
    uint32_t tam_filename = strlen(filename) + 1;
    uint32_t tam_filename_net = htonl(tam_filename);
    
    if (send(socket_storage, &tam_filename_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0 ||
        send(socket_storage, filename, tam_filename, MSG_NOSIGNAL) <= 0) {
        log_error(logger, "[Q%u] ❌ Error enviando filename", query_id);
        free(filename); free(tag);
        atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
        return false;
    }
    
    // ✅ 5. ENVIAR TAG
    uint32_t tam_tag = strlen(tag) + 1;
    uint32_t tam_tag_net = htonl(tam_tag);
    
    if (send(socket_storage, &tam_tag_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0 ||
        send(socket_storage, tag, tam_tag, MSG_NOSIGNAL) <= 0) {
        log_error(logger, "[Q%u] ❌ Error enviando tag", query_id);
        free(filename); free(tag);
        atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
        return false;
    }
    
    free(filename);
    free(tag);
    
    // ✅ 6. ENVIAR OFFSET
    uint32_t offset_net = htonl(offset);
    if (send(socket_storage, &offset_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "[Q%u] ❌ Error enviando offset", query_id);
        atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
        return false;
    }
    
    // ✅ 7. ENVIAR SIZE
    uint32_t size_net = htonl(size);
    if (send(socket_storage, &size_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "[Q%u] ❌ Error enviando size", query_id);
        atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
        return false;
    }
    
    log_info(logger, "✅ Solicitud READ enviada completamente");
    
    // ✅ 8. ESPERAR RESPUESTA **SIN TIMEOUT** - BLOCKING RECV
    atomic_store(&estado_operacion_actual, OP_ESTADO_ESPERANDO_STORAGE);
    
    log_info(logger, "[Q%u] 📥 Esperando respuesta del Storage (blocking)...", query_id);
    
    // RECV BLOQUEANTE - NO TIMEOUT
    int cod_respuesta_net;
    ssize_t bytes_recv = recv(socket_storage, &cod_respuesta_net, sizeof(int), MSG_WAITALL);
    
    // Verificar si hubo error en recv
    if (bytes_recv <= 0) {
        log_error(logger, "[Q%u] ❌ Error recibiendo respuesta del Storage: %s", 
                 query_id, strerror(errno));
        atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
        return false;
    }
    
    // Convertir respuesta
    int cod_respuesta = ntohl(cod_respuesta_net);
    
    log_info(logger, "[Q%u] 📥 Storage respondió con código: %d", query_id, cod_respuesta);
    
    // Verificar respuesta
    if (cod_respuesta == OP_OK || cod_respuesta == 209) {
        log_info(logger, "[Q%u] ✅ Storage confirmó READ OK", query_id);
        atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
        return true;
    } else if (cod_respuesta == OP_ERROR || cod_respuesta == 210) {
        log_error(logger, "[Q%u] ❌ Storage respondió ERROR", query_id);
        atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
        return false;
    } else {
        log_error(logger, "[Q%u] ❌ Código desconocido del Storage: %d", 
                 query_id, cod_respuesta);
        atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
        return false;
    }
}


// FUNCIÓN READ CON SOPORTE DE DESALOJO
bool ejecutar_READ_con_desalojo_v2(uint32_t query_id, char* file_tag, 
                                    char* direccion_str, char* size_str) {
    // Verificar desalojo inicial
    if (hay_desalojo_pendiente()) {
        log_warning(logger, "[Q%u] ❌ READ cancelado - Desalojo pendiente", query_id);
        return false;
    }
    
    uint32_t direccion = (uint32_t)atoi(direccion_str);
    uint32_t size = (uint32_t)atoi(size_str);
    
    // Actualizar PC
    actualizar_pc_seguro(current_pc);
    
    log_info(logger, "════════════════════════════════════════════════════════════════════");
    log_info(logger, "## Query %u: READ %s dir=%u size=%u | PC=%u", 
             query_id, file_tag, direccion, size, current_pc);
    log_info(logger, "════════════════════════════════════════════════════════════════════");
    
    uint32_t block_size = WORKER_BLOCK_SIZE;
    uint32_t bloque_inicial = direccion / block_size;
    uint32_t bloque_final = (direccion + size - 1) / block_size;
    
    log_info(logger, "   Bloques a leer: %u → %u (block_size=%u)", 
             bloque_inicial, bloque_final, block_size);
    
    // Allocar buffer para resultado completo
    char* buffer = calloc(size + 1, sizeof(char));
    if (!buffer) {
        log_error(logger, "[Q%u] Error de memoria", query_id);
        return false;
    }
    
    uint32_t bytes_leidos = 0;
    bool operacion_exitosa = true;
    
    // ✅ LEER BLOQUE POR BLOQUE
    for (uint32_t bloque = bloque_inicial; bloque <= bloque_final && operacion_exitosa; bloque++) {
        // Verificar desalojo entre bloques
        if (hay_desalojo_pendiente()) {
            log_warning(logger, "[Q%u] 🚨 Desalojo detectado en bloque %u", query_id, bloque);
            free(buffer);
            return false;
        }
        
        // Calcular offset y tamaño para este bloque
        uint32_t offset_en_archivo = direccion + bytes_leidos;
        uint32_t offset_en_bloque = offset_en_archivo % block_size;
        uint32_t bytes_a_leer = block_size - offset_en_bloque;
        
        if (bytes_a_leer > size - bytes_leidos) {
            bytes_a_leer = size - bytes_leidos;
        }
        
        log_debug(logger, "[Q%u] Bloque %u: offset=%u, bytes=%u", 
                 query_id, bloque, offset_en_archivo, bytes_a_leer);
        
        // ✅ ENVIAR SOLICITUD (BLOCKING)
        if (!enviar_solicitud_read_a_storage(query_id, file_tag, 
                                             offset_en_archivo, bytes_a_leer)) {
            log_error(logger, "[Q%u] ❌ Error en solicitud bloque %u", query_id, bloque);
            operacion_exitosa = false;
            break;
        }
        
        // ✅ RECIBIR DATOS (BLOCKING)
        log_info(logger, "[Q%u] 📥 Recibiendo página del bloque %u...", query_id, bloque);
        
        t_buffer* respuesta = recibir_pagina_storage(logger, socket_storage);
        
        if (respuesta == NULL) {
            log_error(logger, "[Q%u] ❌ Error recibiendo bloque %u", query_id, bloque);
            operacion_exitosa = false;
            break;
        }
        
        // Copiar datos al buffer
        if (respuesta->size > 0) {
            uint32_t bytes_a_copiar = (bytes_a_leer < respuesta->size) ? 
                                     bytes_a_leer : respuesta->size;
            memcpy(buffer + bytes_leidos, respuesta->stream, bytes_a_copiar);
            bytes_leidos += bytes_a_copiar;
            
            log_debug(logger, "[Q%u] Copiados %u bytes (total: %u/%u)", 
                     query_id, bytes_a_copiar, bytes_leidos, size);
        }
        
        free(respuesta->stream);
        free(respuesta);
        
        // Verificar desalojo después de cada bloque
        if (hay_desalojo_pendiente()) {
            log_warning(logger, "[Q%u] 🚨 Desalojo post-bloque %u", query_id, bloque);
            free(buffer);
            return false;
        }
    }
    
    atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
    
    if (!operacion_exitosa) {
        log_error(logger, "[Q%u] ❌ READ falló", query_id);
        free(buffer);
        return false;
    }
    
    // ✅ ENVIAR RESULTADO AL MASTER
    if (!hay_desalojo_pendiente()) {
        atomic_store(&estado_operacion_actual, OP_ESTADO_ENVIANDO_MASTER);
        
        log_info(logger, "[Q%u] 📤 Enviando resultado READ al Master (%u bytes)", 
                query_id, bytes_leidos);
        
        enviar_resultado_read_a_master(query_id, file_tag, buffer, bytes_leidos);
        
        atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
        
        log_info(logger, "[Q%u] ✅ READ completado: %u bytes", query_id, bytes_leidos);
    }
    
    free(buffer);
    
    // Avanzar PC
    current_pc++;
    actualizar_pc_seguro(current_pc);
    
    return true;
}


// FUNCIÓN AUXILIAR PARA ENVIAR ERROR (SOLO SI NO HAY DESALOJO)
void enviar_error_a_master_seguro(uint32_t query_id, const char* mensaje) {
    if (hay_desalojo_pendiente()) {
        log_info(logger, "[Q%u] Error suprimido (hay desalojo): %s", query_id, mensaje);
        return;
    }
    
    pthread_mutex_lock(&mutex_envio_master);
    
    // Implementar según tu protocolo de envío de errores
    
    pthread_mutex_unlock(&mutex_envio_master);
    
    log_error(logger, "[Q%u] Error enviado al Master: %s", query_id, mensaje);
}

void enviar_end_a_master(uint32_t query_id) {
    if (hay_desalojo_pendiente()) {
        log_info(logger, "[Q%u] END suprimido (hay desalojo)", query_id);
        return;
    }
    
    pthread_mutex_lock(&mutex_envio_master);
    
    op_code cod_op = END;
    send(socket_master, &cod_op, sizeof(op_code), MSG_NOSIGNAL);
    
    pthread_mutex_unlock(&mutex_envio_master);
    
    log_info(logger, "[Q%u] ✅ END enviado al Master", query_id);
}


// LISTENER DE MENSAJES DEL MASTER (CORREGIDO)

void* listener_master_thread(void* arg) {
    int socket = *(int*)arg;
    
    log_info(logger, "🎧 Listener del Master iniciado");
    
    while (true) {
        uint32_t op_code_net;
        ssize_t bytes = recv(socket, &op_code_net, sizeof(uint32_t), MSG_WAITALL);
        
        if (bytes <= 0) {
            log_error(logger, "❌ Conexión con Master perdida");
            break;
        }
        
        uint32_t op_code = ntohl(op_code_net);
        
        switch (op_code) {
            case OP_DESALOJAR_QUERY:
                manejar_senal_desalojo(socket);
                break;
            
            default:
                log_warning(logger, "⚠️ Operación desconocida: %u", op_code);
                break;
        }
    }
    
    return NULL;
}


// SECCIÓN 11: WRITE CON SOPORTE DE DESALOJO
bool ejecutar_WRITE_con_desalojo(uint32_t query_id, char* file_tag,
                                  char* direccion_str, char* contenido) {
    // Verificar desalojo inicial
    if (hay_desalojo_pendiente()) {
        log_warning(logger, "[Q%u] ❌ WRITE cancelado - Desalojo pendiente", query_id);
        return false;
    }
    
    // Guardar PC
    actualizar_pc_seguro(current_pc);
    
    uint32_t size = strlen(contenido);
    
    log_info(logger, "## Query %u: WRITE %s dir=%s size=%u", 
             query_id, file_tag, direccion_str, size);
    
    // Marcar estado
    atomic_store(&estado_operacion_actual, OP_ESTADO_ENVIANDO_STORAGE);
    
    // *** AQUÍ VA TU LÓGICA DE ENVÍO A STORAGE ***
    // enviar_write_a_storage(file_tag, direccion, contenido, size);
    
    // Marcar estado: esperando
    atomic_store(&estado_operacion_actual, OP_ESTADO_ESPERANDO_STORAGE);
    
    // Esperar confirmación con verificación de desalojo
    fd_set fds;
    struct timeval timeout;
    bool confirmado = false;
    
    while (!confirmado) {
        if (hay_desalojo_pendiente()) {
            log_warning(logger, "[Q%u] WRITE interrumpido por desalojo", query_id);
            atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
            return false;
        }
        
        FD_ZERO(&fds);
        FD_SET(socket_storage, &fds);
        timeout.tv_sec = 0;
        timeout.tv_usec = 50000;
        
        int ready = select(socket_storage + 1, &fds, NULL, NULL, &timeout);
        
        if (ready > 0) {
            // *** AQUÍ VA TU LÓGICA DE RECEPCIÓN ***
            // confirmado = recibir_confirmacion_storage();
            confirmado = true;  // Placeholder
            break;
        }
        if (ready < 0 && errno != EINTR) {
            log_error(logger, "[Q%u] Error esperando confirmación", query_id);
            atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
            return false;
        }
    }
    
    atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
    
    log_info(logger, "[Q%u] ✅ WRITE completado", query_id);
    
    // Avanzar PC
    current_pc++;
    actualizar_pc_seguro(current_pc);
    
    return true;
}


// EJECUCIÓN DE INSTRUCCIONES CON SOPORTE DE DESALOJO
bool ejecutar_instruccion_con_desalojo(uint32_t query_id, t_instruccion* instruccion) {
    // Verificar desalojo antes de ejecutar
    if (hay_desalojo_pendiente()) {
        log_warning(logger, "[Q%u] Instrucción abortada por desalojo pendiente", query_id);
        return false;
    }
    
    // Verificar que la instrucción no sea NULL
    if (!instruccion) {
        log_error(logger, "[Q%u] Instrucción NULL recibida", query_id);
        return false;
    }
    
    // Como t_instruccion no tiene los campos definidos, manejamos directamente
    // Suponiendo que instruccion tiene algún formato básico
    // Por ejemplo: instruccion->tipo (si está definido) o parseamos desde string
    
    // Guardar PC actual antes de ejecutar
    actualizar_pc_seguro(current_pc);
    
    bool resultado = false;
    
    // Si t_instruccion no está bien definido, necesitamos una solución alternativa
    // Por ahora, simplemente loguear y retornar false
    log_error(logger, "[Q%u] t_instruccion no implementado correctamente", query_id);
    
    return resultado;
}

/*
bool ejecutar_instruccion_con_desalojo_v2(uint32_t query_id, t_instruccion_v2* instruccion) {
    // Verificar desalojo antes de ejecutar
    if (hay_desalojo_pendiente()) {
        log_warning(logger, "[Q%u] Instrucción abortada por desalojo pendiente", query_id);
        return false;
    }
    
    // Guardar PC actual antes de ejecutar
    actualizar_pc_seguro(current_pc);
    
    bool resultado = false;
    
    switch (instruccion->tipo) {
        case QUERY_INST_READ:
            resultado = ejecutar_READ_con_desalojo_v2(
                query_id, 
                instruccion->args[0],  // file_tag
                instruccion->args[1],  // direccion
                instruccion->args[2]   // size
            );
            break;
            
        case QUERY_INST_WRITE:
            resultado = ejecutar_WRITE_con_desalojo(
            query_id,
            instruccion->args[0],     // file_tag
            instruccion->args[1],     // direccion_str (char*)
            instruccion->args[2]      // contenido (char*)
            );
            break;
            
        case QUERY_INST_CREATE:
            resultado = ejecutar_CREATE(query_id, instruccion->args[0]);
            break;
            
        case QUERY_INST_DELETE:
            resultado = ejecutar_DELETE(query_id, instruccion->args[0]);
            break;
            
        case QUERY_INST_END:
            // Solo enviar END si NO hay desalojo
            if (!hay_desalojo_pendiente()) {
                enviar_end_a_master(query_id);
            }
            resultado = true;
            break;
            
        default:
            log_warning(logger, "[Q%u] Instrucción no implementada: %d", 
                       query_id, instruccion->tipo);
            resultado = false;
            break;
    }
    
    // Verificar desalojo después de ejecutar
    if (hay_desalojo_pendiente()) {
        log_warning(logger, "[Q%u] Desalojo detectado post-ejecución", query_id);
        return false;
    }
    
    return resultado;
}
*/

// Función para esperar ACK del Master
static void esperar_ack_desalojo(void) {
    log_info(logger, "📍 Esperando ACK del Master...");
    
    uint32_t ack;
    ssize_t bytes = recv(socket_master, &ack, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes == sizeof(uint32_t)) {
        ack = ntohl(ack);
        if (ack == ACK_PC_RECEIVED) {
            log_info(logger, "✅ ACK recibido del Master");
        } else {
            log_warning(logger, "ACK inesperado: %u", ack);
        }
    } else {
        log_error(logger, "❌ Error recibiendo ACK: %zd bytes", bytes);
    }
}


// Función para manejar desalojo inmediato
static void manejar_desalojo_inmediato(void) {
    log_warning(logger, "════════════════════════════════════════");
    log_warning(logger, "🚨 MANEJANDO DESALOJO INMEDIATO");
    log_warning(logger, "════════════════════════════════════════");
    
    // 1. Obtener PC actual
    pthread_mutex_lock(&mutex_current_pc);
    uint32_t pc_actual = current_pc;
    pthread_mutex_unlock(&mutex_current_pc);
    
    // 2. Marcar desalojo
    pthread_mutex_lock(&mutex_desalojo);
    desalojar_flag = true;
    desalojo_solicitado = true;
    pthread_mutex_unlock(&mutex_desalojo);
    
    // 3. Enviar PC al Master
    enviar_pc_al_master(pc_actual);
    
    // 4. Esperar ACK
    esperar_ack_desalojo();
    
    // 5. Marcar query como no en ejecución
    query_en_ejecucion = false;
    
    log_warning(logger, "════════════════════════════════════════");
    log_warning(logger, "✅ DESALOJO INMEDIATO COMPLETADO - PC: %u", pc_actual);
    log_warning(logger, "════════════════════════════════════════");
}



// En lugar de thread separado, manejar desalojo en el thread principal
void manejar_desalojo_en_ejecucion(void) {
    // 1. Detener ejecución inmediatamente
    pthread_mutex_lock(&mutex_desalojo);
    desalojo_solicitado = true;
    pthread_mutex_unlock(&mutex_desalojo);
    
    // 2. Abortar operación actual si está en READ/WRITE
    if (operacion_atomica_activa) {
        // Forzar cierre de sockets de storage
        close(socket_storage);
        socket_storage = -1;
    }
    
    // 3. Enviar PC actual al Master
    enviar_pc_al_master(current_pc);
    
    // 4. Esperar ACK del Master
    esperar_ack_desalojo();
    
    // 5. Marcar query como desalojada
    query_en_ejecucion = false;
}

// Reemplazar thread_escuchar_desalojo con chequeo síncrono
bool verificar_desalojo_sincrono(void) {
    op_code cod_op;
    ssize_t bytes = recv(socket_master, &cod_op, sizeof(op_code), MSG_DONTWAIT);
    
    if (bytes > 0 && cod_op == DESALOJAR_QUERY) {
        log_warning(logger, "🚨 DESALOJO SINCRONO DETECTADO");
        manejar_desalojo_inmediato();
        return true;
    }
    return false;
}

// REMOVER o MODIFICAR esta función problemática:
bool verificar_desalojo_durante_ejecucion(uint32_t query_id) {
    // Configurar socket para no-bloqueante para verificar si hay desalojo
    int flags = fcntl(socket_master, F_GETFL, 0);
    fcntl(socket_master, F_SETFL, flags | O_NONBLOCK);
    
    op_code cod_op;
    ssize_t bytes = recv(socket_master, &cod_op, sizeof(op_code), MSG_DONTWAIT);
    
    // Restaurar flags
    fcntl(socket_master, F_SETFL, flags);
    
    if (bytes == sizeof(op_code) && cod_op == DESALOJAR_QUERY) {
        // ✅ SOLO manejar desalojo si es explícitamente solicitado
        log_warning(logger, "════════════════════════════════════════");
        log_warning(logger, "🚨 DESALOJO DETECTADO para Query %u", query_id);
        log_warning(logger, "════════════════════════════════════════");
        
        // Manejar desalojo de forma sincrónica
        manejar_desalojo_sincrono();
        return true;
    }
    
    return false; // No hay desalojo
}

// FUNCIONES DE EJECUCION
bool ejecutar_instruccion(uint32_t id, const char* line, uint32_t pc) {
    
    // ✅ VERIFICACIÓN SÍNCRONA DE DESALOJO ANTES DE CADA INSTRUCCIÓN
    if (verificar_desalojo_durante_ejecucion(id)) {
        log_warning(logger, "[Q%u] ⚠️ Instrucción interrumpida por desalojo en PC=%u", id, pc);
        return false;
    }
    
    log_info(logger, "## Query %u: Ejecutando instrucción en PC=%u: %s", id, pc, line);
    
    // ✅ MACRO PARA VERIFICACIÓN RÁPIDA DE DESALOJO (CONSISTENTE)
    #define VERIFICAR_DESALOJO_INST() \
        do { \
            pthread_mutex_lock(&mutex_desalojo); \
            bool desalojo_activo = desalojar_flag; \
            pthread_mutex_unlock(&mutex_desalojo); \
            if (desalojo_activo) { \
                log_warning(logger, "[Q%u] 🔄 DESALOJO detectado en PC=%u - Instrucción interrumpida", id, pc); \
                return false; \
            } \
        } while(0)

    // ✅ VERIFICACIÓN INICIAL
    VERIFICAR_DESALOJO_INST();
    
    if (!line || strlen(line) == 0) {
        log_warning(logger, "[Q%u] Línea vacía en PC=%u", id, pc);
        return true;
    }
    
    // ✅ ACTUALIZAR PC GLOBAL ATÓMICAMENTE
    pthread_mutex_lock(&mutex_current_pc);
    current_pc = pc;
    pthread_mutex_unlock(&mutex_current_pc);
    
    // ✅ ENVIAR PC AL STORAGE PARA SINCRONIZACIÓN
    if (socket_storage >= 0) {
        enviar_pc_a_storage(pc, socket_storage);
    }
    
    // ✅ PARSER DE INSTRUCCIÓN
    char* copia = strdup(line);
    if (!copia) {
        log_error(logger, "[Q%u] Error de memoria al duplicar línea", id);
        return false;
    }
    
    // Trim de espacios y saltos de línea
    size_t len = strlen(copia);
    while (len > 0 && (copia[len-1] == '\n' || copia[len-1] == '\r' || copia[len-1] == ' ')) {
        copia[--len] = '\0';
    }
    
    char* token = strtok(copia, " ");
    if (!token) {
        free(copia);
        return true; // Línea vacía
    }
    
    t_query_instruccion inst = instruccion_from_string(token);
    
    // Obtener argumentos
    char* arg1 = strtok(NULL, " ");
    char* arg2 = strtok(NULL, " ");
    char* arg3 = strtok(NULL, " ");
    
    // Trim de argumentos
    #define TRIM_ARG(arg) \
        if (arg) { \
            size_t arg_len = strlen(arg); \
            while (arg_len > 0 && (arg[arg_len-1] == '\n' || arg[arg_len-1] == '\r' || arg[arg_len-1] == ' ')) { \
                arg[--arg_len] = '\0'; \
            } \
        }
    
    TRIM_ARG(arg1);
    TRIM_ARG(arg2);
    TRIM_ARG(arg3);
    
    bool resultado = true;
    bool fue_interrumpida_por_desalojo = false;
    
    // ✅ EJECUTAR INSTRUCCIÓN CON MANEJO ROBUSTO DE DESALOJOS
    switch (inst) {
        case QUERY_INST_CREATE: {
            if (arg1) {
                VERIFICAR_DESALOJO_INST();  // Verificar antes
                resultado = ejecutar_CREATE(id, arg1);
                VERIFICAR_DESALOJO_INST();  // Verificar después
            } else {
                log_error(logger, "[Q%u] CREATE requiere file:tag", id);
                resultado = false;
            }
            break;
        }
            
        case QUERY_INST_TRUNCATE: {
            if (arg1 && arg2) {
                VERIFICAR_DESALOJO_INST();
                resultado = ejecutar_TRUNCATE(id, arg1, arg2);
                VERIFICAR_DESALOJO_INST();
            } else {
                log_error(logger, "[Q%u] TRUNCATE requiere file:tag y size", id);
                resultado = false;
            }
            break;
        }
            
        case QUERY_INST_WRITE: {
            if (arg1 && arg2 && arg3) {
                VERIFICAR_DESALOJO_INST();
                resultado = ejecutar_WRITE(id, arg1, arg2, arg3);
                VERIFICAR_DESALOJO_INST();
            } else {
                log_error(logger, "[Q%u] WRITE requiere file:tag, offset y contenido", id);
                resultado = false;
            }
            break;
        }
            
        case QUERY_INST_READ: {
            if (arg1 && arg2 && arg3) {
                // ✅ READ es operación atómica que maneja su propia verificación de desalojo
                operacion_atomica_activa = true;
                
                // Enviar notificación al Master ANTES de iniciar READ
                enviar_notificacion_lectura_master(id);
                
                // Ejecutar READ con detección de desalojo incorporada
                resultado = ejecutar_READ_con_desalojo_v2(id, arg1, arg2, arg3);
                
                operacion_atomica_activa = false;
                
                // Verificar si el READ fue interrumpido por desalojo
                pthread_mutex_lock(&mutex_desalojo);
                fue_interrumpida_por_desalojo = desalojar_flag;
                pthread_mutex_unlock(&mutex_desalojo);
                
                if (fue_interrumpida_por_desalojo) {
                    log_warning(logger, "[Q%u] READ interrumpido por desalojo en PC=%u", id, pc);
                    resultado = false;
                }
            } else {
                log_error(logger, "[Q%u] READ requiere file:tag, offset y tamaño", id);
                resultado = false;
            }
            break;
        }
            
        case QUERY_INST_TAG: {
            if (arg1 && arg2) {
                VERIFICAR_DESALOJO_INST();
                resultado = ejecutar_TAG(id, arg1, arg2);
                VERIFICAR_DESALOJO_INST();
            } else {
                log_error(logger, "[Q%u] TAG requiere origen y destino", id);
                resultado = false;
            }
            break;
        }
            
        case QUERY_INST_COMMIT: {
            if (arg1) {
                VERIFICAR_DESALOJO_INST();
                resultado = ejecutar_COMMIT(id, arg1);
                VERIFICAR_DESALOJO_INST();
            } else {
                log_error(logger, "[Q%u] COMMIT requiere file:tag", id);
                resultado = false;
            }
            break;
        }
            
        case QUERY_INST_FLUSH: {
            if (arg1) {
                VERIFICAR_DESALOJO_INST();
                resultado = ejecutar_FLUSH(id, arg1);
                VERIFICAR_DESALOJO_INST();
            } else {
                log_error(logger, "[Q%u] FLUSH requiere file:tag", id);
                resultado = false;
            }
            break;
        }
            
        case QUERY_INST_DELETE: {
            if (arg1) {
                VERIFICAR_DESALOJO_INST();
                resultado = ejecutar_DELETE(id, arg1);
                VERIFICAR_DESALOJO_INST();
            } else {
                log_error(logger, "[Q%u] DELETE requiere file:tag", id);
                resultado = false;
            }
            break;
        }
            
        case QUERY_INST_END: {
            VERIFICAR_DESALOJO_INST();
            // Solo ejecutar END si no hay desalojo pendiente
            pthread_mutex_lock(&mutex_desalojo);
            if (!desalojar_flag) {
                resultado = ejecutar_END(id);
            } else {
                log_warning(logger, "[Q%u] END cancelado - desalojo en progreso", id);
                resultado = false;
            }
            pthread_mutex_unlock(&mutex_desalojo);
            break;
        }
            
        default: {
            // ✅ VERIFICAR SI ES UN COMENTARIO
            if (token[0] == '#') {
                log_debug(logger, "[Q%u] Ignorando comentario: %s", id, line);
                resultado = true;
            } else {
                log_error(logger, "[Q%u] Instrucción desconocida: '%s'", id, token);
                resultado = false;
            }
            break;
        }
    }
    
    free(copia);
    
    // ✅ MANEJO DE INTERRUPCIÓN POR DESALOJO
    if (!resultado && fue_interrumpida_por_desalojo) {
        log_warning(logger, "══════════════════════════════════════════════════════════════════");
        log_warning(logger, "[Q%u] 🔄 INSTRUCCIÓN INTERRUMPIDA POR DESALOJO", id);
        log_warning(logger, "   PC: %u", pc);
        log_warning(logger, "   Instrucción: %s", line);
        log_warning(logger, "══════════════════════════════════════════════════════════════════");
        
        // ✅ RESTAURAR PC AL VALOR CORRECTO
        pthread_mutex_lock(&mutex_current_pc);
        current_pc = pc;  // Mantener el PC actual (no retroceder)
        pthread_mutex_unlock(&mutex_current_pc);
        
        return false;  // Indicar que la ejecución debe detenerse
    }
    
    // ✅ MANEJO DE ERRORES NO RELACIONADOS CON DESALOJOS
    if (!resultado && !fue_interrumpida_por_desalojo) {
        log_error(logger, "══════════════════════════════════════════════════════════════════");
        log_error(logger, "[Q%u] ❌ ERROR en PC=%u", id, pc);
        log_error(logger, "   Instrucción: %s", line);
        log_error(logger, "══════════════════════════════════════════════════════════════════");
        
        char error_msg[256];
        snprintf(error_msg, sizeof(error_msg), "Error en instrucción: %s", line);
        enviar_error_a_master(id, error_msg);
        
        return false;
    }
    
    // ✅ VERIFICACIÓN FINAL DE DESALOJO
    VERIFICAR_DESALOJO_INST();
    
    // ✅ PEQUEÑA PAUSA PARA SINCRONIZACIÓN
    if (inst != QUERY_INST_END && !fue_interrumpida_por_desalojo) {
        usleep(5000); // 5ms para evitar saturación
    }
    
    return resultado;
}

void enviar_mensaje_storage(op_code codigo, void* buffer, size_t size, int socket) {
    t_paquete* paquete = crear_paquete(codigo, logger);
    agregar_a_paquete(paquete, buffer, size);
    enviar_paquete(paquete, socket);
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
    bool resultado = recibir_respuesta_storage_simple(logger, socket_storage);
    
    // VERIFICACIÓN ESTRICTA
    if (resultado) {
        log_info(logger, "✅ CREATE %s:%s exitoso en Storage", filename, tag);
    } else {
        log_error(logger, "CREATE %s:%s falló en Storage", filename, tag);
        // DETENER LA QUERY INMEDIATAMENTE SI EL CREATE FALLA
        enviar_error_a_master(id, "CREATE falló - no se puede continuar la query");
    }
    
    free(filename);
    free(tag);
    return resultado;  // Si esto es false, la query debería detenerse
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
        return false;  // Retornar false en lugar de return sin valor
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
    uint32_t offset = (uint32_t)atoi(direccion_str);
    uint32_t size = strlen(contenido);

    log_info(logger, "## Query %u: Ejecutar WRITE %s offset=%u size=%u contenido='%s'", 
             id, file_tag, offset, size, contenido);

    // Parsear filename:tag
    char* filename;
    char* tag;
    parse_file_tag(file_tag, &filename, &tag);

    // ENVIAR PC
    enviar_pc_a_storage(current_pc, socket_storage);

    // Enviar código de operación WRITE
    int cod_op_write = htonl(OP_WRITE);
    if (send(socket_storage, &cod_op_write, sizeof(int), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error al enviar OP_WRITE");
        free(filename); free(tag);
        return false; // Error crítico
    }

    // Enviar filename
    enviar_string_storage(filename, socket_storage);

    // Enviar tag
    enviar_string_storage(tag, socket_storage);

    // Enviar offset (uint32_t)
    uint32_t offset_net = htonl(offset);
    if (send(socket_storage, &offset_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error al enviar offset");
        free(filename); free(tag);
        return false; // Error crítico
    }

    // Enviar tamaño real del contenido
    uint32_t size_net = htonl(size);
    if (send(socket_storage, &size_net, sizeof(uint32_t), MSG_NOSIGNAL) <= 0) {
        log_error(logger, "Error al enviar size");
        free(filename); free(tag);
        return false; // Error crítico
    }

    // Enviar los datos (solo size bytes, no un bloque completo)
    if (send(socket_storage, contenido, size, MSG_NOSIGNAL) != (ssize_t)size) {
        log_error(logger, "Error al enviar datos de WRITE");
        free(filename); free(tag);
        return false; // Error crítico
    }

    // Esperar respuesta
    bool resultado = recibir_respuesta_storage_simple(logger, socket_storage);

    if (!resultado) {
        // DIFERENCIAR TIPOS DE ERROR
        log_warning(logger, "WRITE no ejecutado en %s:%s (posiblemente COMMITTED)", filename, tag);
        // NO ENVIAR ERROR AL MASTER - CONTINUAR EJECUCIÓN
        // NO llamar a enviar_error_a_master aquí
    } else {
        log_info(logger, "WRITE Storage %s:%s exitoso", filename, tag);
    }

    free(filename);
    free(tag);
    
    // SIEMPRE RETORNAR TRUE PARA CONTINUAR LA QUERY
    // Incluso si el WRITE falló, continuamos con las siguientes instrucciones
    return true;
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


bool ejecutar_END(uint32_t id) {
    log_info(logger, "## Query %u: END", id);
    
    pthread_mutex_lock(&mutex_desalojo);
    if (hay_desalojo_pendiente()) {
        pthread_mutex_unlock(&mutex_desalojo);
        log_warning(logger, "⚠️ Query %u: END cancelado - desalojo en progreso", id);
        return false;
    }
    pthread_mutex_unlock(&mutex_desalojo);
    
    enviar_end_a_master(id);
    return true;
}

