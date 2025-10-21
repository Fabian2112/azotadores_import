#include "worker.h"

// Variables GLOBALES
t_log* logger = NULL;
t_config* config = NULL;
int socket_storage = -1;
int socket_master  = -1;
uint32_t BLOCK_SIZE_BYTES = 0;
char* WORKER_ID = NULL;
static bool IS_MOCK = false;

// ---- Inicialización ----
void iniciar_worker(char* config_path, char* log_path, char* worker_id) {
    logger = iniciar_logger(log_path, "WORKER");
    config = iniciar_config(config_path);
    
    //codigo para testear worker sin otros modulos
    const char* mode = config_get_string_value(config, "MODE");
    IS_MOCK = (mode && strcmp(mode, "MOCK") == 0);
    //

    WORKER_ID = strdup(worker_id);

    log_info(logger, "Worker iniciado. ID: %s", WORKER_ID);
}

t_log* iniciar_logger(char* log_path, char* process_name)
{
	t_log* nuevo_logger = log_create(log_path, process_name, 1, LOG_LEVEL_INFO);
	
	if(nuevo_logger == NULL){
		perror("Hubo un error al crear el logger");
		exit(EXIT_FAILURE);
	}

	return nuevo_logger;
}

t_config* iniciar_config(char* config_path)
{	
	t_config* nuevo_config = config_create(config_path);

	if(nuevo_config == NULL){
		perror("Error al cargar el config");
		exit(EXIT_FAILURE);
	}

	return nuevo_config;
}

void iniciar_memoria(){
    uint32_t tam_memoria = config_get_int_value(config, "TAM_MEMORIA");
    uint32_t retardo = config_get_int_value(config, "RETARDO_MEMORIA");
    char* algoritmo = config_get_string_value(config, "ALGORITMO_REEMPLAZO");
    uint32_t tam_pagina = BLOCK_SIZE_BYTES;

    log_info(logger, "Inicializando memoria interna: %u bytes, página=%u, retardo=%u ms, algoritmo=%s", tam_memoria, tam_pagina, retardo, algoritmo);

    memory_init(tam_memoria, tam_pagina, retardo, algoritmo);
}

// ---- Conectar y pedir block size al Storage ----
int conectar_storage(void) {
    //codigo para testear worker sin otros modulos
    if (IS_MOCK) { 
        log_info(logger, "[MOCK] Saltando conexión a Storage");
        return 0;
    }
    //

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
    //codigo para testear worker sin otros modulos
    if (IS_MOCK) {
        BLOCK_SIZE_BYTES = (uint32_t) config_get_int_value(config, "BLOCK_SIZE_MOCK");
        log_info(logger, "[MOCK] BLOCK_SIZE=%u", BLOCK_SIZE_BYTES);
        return 0;
    }
    //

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
    BLOCK_SIZE_BYTES = size;
    log_info(logger, "Handshake Storage OK. BLOCK_SIZE = %u bytes", BLOCK_SIZE_BYTES);

    eliminar_paquete(resp);
    return 0;
}

// ---- Conectar al Master y enviar ID ----
int conectar_master(void) {
    //codigo para testear worker sin otros modulos
    if (IS_MOCK) {
        log_info(logger, "[MOCK] Saltando conexión a Master");
        return 0;
    }
    //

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
    //codigo para testear worker sin otros modulos
    if (IS_MOCK) {
        log_info(logger, "[MOCK] Handshake Master omitido");
        return 0;
    }
    //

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
                t_paquete* paquete = recibir_paquete(socket_master);
                if (!paquete) break;

                log_info(logger, "Recibida orden ASSIGN_QUERY");                
                t_query query;

                int offset = 0;
                memcpy(&query.id, paquete->buffer + offset, sizeof(uint32_t));
                offset += sizeof(uint32_t);
                memcpy(&query.pc, paquete->buffer + offset, sizeof(uint32_t));
                offset += sizeof(uint32_t);
                query.path = strdup(paquete->buffer + offset);

                log_info(logger, "## Query %u: Se recibe la Query. El path de operaciones es: %s", query.id, query.path);

                ejecutar_query(&query);

                free(query.path);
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

// ---- Ejecutar Query ----
void ejecutar_query(t_query* q) {
    const char* base_path = config_get_string_value(config, "PATH_QUERIES");
    char fullpath[PATH_MAX];
    
    snprintf(fullpath, sizeof(fullpath), "%s/%s", base_path, q->path);
    log_info(logger, "## Query %u: Se recibe la Query. El path de operaciones es: %s", q->id, fullpath);

    FILE* file = fopen(fullpath, "r");
    if (!file) {
        log_error(logger, "No se pudo abrir la query: %s", fullpath);
        return;
    }

    char* line = NULL;
    size_t len = 0;
    uint32_t pc = 0;

    while (getline(&line, &len, file) != -1) {
        pc++;
        if (pc <= q->pc) continue;  // si reanuda una query desalojada
        
        line[strcspn(line, "\n")] = '\0'; // limpiar salto de línea
        if (strlen(line) == 0) continue;  // ignorar líneas vacías

        log_info(logger, "## Query %u: FETCH - Program Counter: %u - %s", q->id, pc, line);
        ejecutar_instruccion(q->id, line);
        log_info(logger, "## Query %u: - Instrucción realizada: %s", q->id, line);

        // TODO: parsear y ejecutar realmente cada instrucción
    }

    free(line);
    fclose(file);
    log_info(logger, "## Query %u: Finalizada.", q->id);
}


// ---- Cleanup ----
void finalizar_worker(void) {
    if (socket_master != -1) liberar_conexion(socket_master);
    if (socket_storage != -1) liberar_conexion(socket_storage);

    memory_destroy();

    if (config) config_destroy(config);
    if (logger) log_destroy(logger);
    if (WORKER_ID) free(WORKER_ID);    
}
