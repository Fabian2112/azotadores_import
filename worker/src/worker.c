// worker.c
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>
#include <commons/log.h>
#include <commons/config.h>
#include <protocolo.h>        // tu protocolo compartido
#include <utils/hello.h>      


// Variables GLOBALES
t_log* logger = NULL;
t_config* config = NULL;
int socket_storage = -1;
int socket_master  = -1;
uint32_t BLOCK_SIZE = 0;
char* WORKER_ID = NULL;

// ---- Inicialización ----
void iniciar_worker(const char* config_path, const char* log_path, const char* worker_id) {
    logger = iniciar_logger((char*)log_path, "WORKER");
    config = leer_config((char*)config_path);

    WORKER_ID = strdup(worker_id);

    log_info(logger, "Worker iniciado. ID: %s", WORKER_ID);
}

// ---- Conectar y pedir block size al Storage ----
int conectar_storage(void) {
    char* ip_storage = config_get_string_value(config, "IP_STORAGE");
    char* puerto_storage = config_get_string_value(config, "PUERTO_STORAGE");

    log_info(logger, "Intentando conectar al Storage %s:%s", ip_storage, puerto_storage);
    socket_storage = crear_conexion(ip_storage, puerto_storage);
    if (socket_storage == -1) {
        log_error(logger, "No se pudo conectar al Storage");
        return -1;
    }
    log_info(logger, "Conexión con Storage establecida (%d)", socket_storage);
    return 0;
}

int handshake_storage_pedir_blocksize(void) {
    // Enviar petición GET_BLOCK_SIZE 
    t_paquete* p = crear_paquete(GET_BLOCK_SIZE);
    enviar_paquete(p, socket_storage);
    eliminar_paquete(p);

    // Esperar respuesta: BLOCK_SIZE
    int cod = recibir_operacion(socket_storage);
    if (cod != BLOCK_SIZE) {
        log_error(logger, "Handshake con Storage falló: codigo recibido %d", cod);
        return -1;
    }

    t_paquete* resp = recibir_paquete(socket_storage);
    if (!resp || resp->size < sizeof(uint32_t)) {
        log_error(logger, "Respuesta BLOCK_SIZE inválida");
        if (resp) eliminar_paquete(resp);
        return -1;
    }

    uint32_t size;
    memcpy(&size, resp->buffer, sizeof(uint32_t));
    BLOCK_SIZE = size;
    log_info(logger, "Handshake Storage OK. BLOCK_SIZE = %u bytes", BLOCK_SIZE);

    eliminar_paquete(resp);
    return 0;
}

// ---- Conectar al Master y enviar ID ----
int conectar_master(void) {
    char* ip_master = config_get_string_value(config, "IP_MASTER");
    char* puerto_master = config_get_string_value(config, "PUERTO_MASTER");

    log_info(logger, "Intentando conectar al Master %s:%s", ip_master, puerto_master);
    socket_master = crear_conexion(ip_master, puerto_master);
    if (socket_master == -1) {
        log_error(logger, "No se pudo conectar al Master");
        return -1;
    }
    log_info(logger, "Conexión con Master establecida (%d)", socket_master);
    return 0;
}

int handshake_master_enviar_id(void) {
    // Enviar HANDSHAKE_WORKER con el ID del worker
    t_paquete* p = crear_paquete(HANDSHAKE_WORKER);
    agregar_a_paquete(p, WORKER_ID, strlen(WORKER_ID) + 1);
    enviar_paquete(p, socket_master);
    eliminar_paquete(p);

    // opcional: esperar confirmación del master (si implementaste)
    int cod = recibir_operacion(socket_master);
    if (cod == CONFIRMATION) {
        t_paquete* resp = recibir_paquete(socket_master);
        if (resp && resp->size == sizeof(uint8_t)) {
            uint8_t ok = *((uint8_t*) resp->buffer);
            eliminar_paquete(resp);
            if (ok) {
                log_info(logger, "Master confirmó handshake del Worker %s", WORKER_ID);
                return 0;
            } else {
                log_warning(logger, "Master rechazó handshake del Worker");
                return -1;
            }
        } else {
            if (resp) eliminar_paquete(resp);
            log_warning(logger, "Confirmación del Master inválida");
            return -1;
        }
    } else {
        // Si no se espera confirmación, no es fatal; dejamos continuar.
        log_info(logger, "Handshake Master enviado (no se recibió CONFIRMATION, cod=%d).", cod);
        return 0;
    }
}

// ---- Placeholder: bucle para recibir mensajes del Master ----
void bucle_escuchar_master(void) {
    log_info(logger, "Entrando al loop de escucha del Master...");
    while (1) {
        int cod = recibir_operacion(socket_master);
        if (cod == -1) {
            log_warning(logger, "Se perdió la conexión con Master");
            break;
        }

        switch (cod) {
            case ASSIGN_QUERY: {
                // recibir paquete con datos: QUERY_ID, PATH, PC (convenio que acuerden)
                t_paquete* paquete = recibir_paquete(socket_master);
                if (!paquete) break;
                // parsear paquete->buffer segun su formato (ej: lista de strings)
                log_info(logger, "Recibida orden ASSIGN_QUERY (debes implementar su parseo)");
                eliminar_paquete(paquete);
                break;
            }
            // manejar desalojos, por ejemplo:
            // case DESALOJO: ...
            default:
                log_warning(logger, "Cod_op no reconocido desde Master: %d", cod);
                break;
        }
    }
}

// ---- Cleanup ----
void finalizar_worker(void) {
    if (socket_master != -1) close(socket_master);
    if (socket_storage != -1) close(socket_storage);
    if (config) config_destroy(config);
    if (logger) log_destroy(logger);
    if (WORKER_ID) free(WORKER_ID);
}
