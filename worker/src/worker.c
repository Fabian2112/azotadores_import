
#include "queryHelper.h"
#include "memoryHelper.h"

// VARIABLES GLOBALES


static uint32_t query_actual_id = 0;

static volatile bool desalojo_solicitado = false;
static volatile bool desalojo_en_progreso = false;

static volatile bool esperando_envio_pc = false;

static volatile bool desalojar_flag = false;
static bool detener_query_actual = false;
static bool desalojo_listo = false;
static bool master_esperando_pc = false;

static pthread_mutex_t mutex_desalojo_sinc = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t mutex_ejecucion = PTHREAD_MUTEX_INITIALIZER;

static pthread_cond_t cond_desalojo_iniciado = PTHREAD_COND_INITIALIZER;
static pthread_cond_t cond_desalojo_finalizado = PTHREAD_COND_INITIALIZER;

// Semaforos para sincronización master-worker
static sem_t sem_desalojo_iniciado;
static sem_t sem_pc_enviado;
static sem_t sem_ack_recibido;

// Flag para operaciones atómicas
static volatile bool operacion_atomica_activa = false;


#define OPERACION_ATOMICA_INICIADA  0xE1E1E1E1
#define OPERACION_ATOMICA_COMPLETADA 0xD0D0D0D0
#define OPERACION_ATOMICA_INTERRUMPIDA 0xDEADDEAD


#define VERIFICAR_DESALOJO_RETORNA_FALSE() \
    do { \
        if (desalojo_solicitado && !operacion_atomica_activa) { \
            log_warning(logger, "[Q%u] Desalojo detectado, abortando operación", query_actual_id); \
            return false; \
        } \
    } while(0)

#define VERIFICAR_DESALOJO_RETORNA_NULL() \
    do { \
        if (desalojo_solicitado && !operacion_atomica_activa) { \
            log_warning(logger, "[Q%u] Desalojo detectado, retornando NULL", query_actual_id); \
            return NULL; \
        } \
    } while(0)

// En el Worker, al iniciar READ/WRITE:
void iniciar_operacion_atomica(uint32_t query_id, uint32_t pc) {
    if (socket_storage >= 0) {
        uint32_t marker = htonl(OPERACION_ATOMICA_INICIADA);
        send(socket_storage, &marker, sizeof(uint32_t), MSG_NOSIGNAL);
        
        uint32_t query_id_net = htonl(query_id);
        send(socket_storage, &query_id_net, sizeof(uint32_t), MSG_NOSIGNAL);
        
        uint32_t pc_net = htonl(pc);
        send(socket_storage, &pc_net, sizeof(uint32_t), MSG_NOSIGNAL);
    }
}

// Función principal para manejar desalojo (síncrona, en thread principal)
void manejar_desalojo_sincrono(void) {
    log_info(logger, "════════════════════════════════════════");
    log_info(logger, "🚨 INICIANDO PROTOCOLO DE DESALOJO SÍNCRONO");
    log_info(logger, "════════════════════════════════════════");
    
    // Marcar que estamos en desalojo
    desalojo_solicitado = true;
    desalojo_en_progreso = true;
    
    // 1. Notificar al master que iniciamos desalojo
    log_info(logger, "📤 Notificando inicio de desalojo al master");
    sem_post(&sem_desalojo_iniciado);
    
    // 2. Esperar a que el master nos pida el PC
    log_info(logger, "⏳ Esperando solicitud de PC del master...");
    sem_wait(&sem_pc_enviado);
    
    // 3. Obtener PC actual de forma atómica
    pthread_mutex_lock(&mutex_current_pc);
    uint32_t pc_actual = current_pc;
    pthread_mutex_unlock(&mutex_current_pc);
    
    // 4. Enviar PC al master
    enviar_pc_al_master(pc_actual);
    
    // 5. Esperar ACK del master
    log_info(logger, "📍 Esperando ACK del master...");
    sem_wait(&sem_ack_recibido);
    
    // 6. Marcar desalojo como completado y notificar al thread principal
    pthread_mutex_lock(&mutex_desalojo_completo);
    desalojo_completado = true;
    pc_desalojo = pc_actual;
    pthread_cond_signal(&cond_desalojo_completo);
    pthread_mutex_unlock(&mutex_desalojo_completo);
    
    // 7. Completar desalojo
    desalojo_en_progreso = false;
    query_en_ejecucion = false;
    
    log_info(logger, "════════════════════════════════════════");
    log_info(logger, "✅ DESALOJO COMPLETADO - PC: %u", pc_actual);
    log_info(logger, "════════════════════════════════════════");
}


// Función para recibir con detección de desalojo
ssize_t recibir_con_deteccion_desalojo(int socket, void* buffer, size_t size, int flags) {
    while (true) {
        // 🔎 Verificar si hay desalojo activo antes de intentar recibir
        if (desalojo_solicitado && !operacion_atomica_activa) {
            log_warning(logger, "[Q%u] 🚨 Recepción interrumpida por desalojo", query_actual_id);
            return 0; // Indica interrupción
        }

        // ✅ Espera bloqueante en el socket
        ssize_t bytes = recv(socket, buffer, size, flags);

        if (bytes < 0) {
            if (errno == EINTR) {
                // Si fue interrumpido por señal, reintentar
                continue;
            }
            log_error(logger, "[Q%u] Error en recv: %s", query_actual_id, strerror(errno));
            return -1;
        }

        if (bytes == 0) {
            // Conexión cerrada
            log_warning(logger, "[Q%u] Conexión cerrada por el peer", query_actual_id);
            return 0;
        }

        // ✅ Si recibimos datos, devolverlos normalmente
        return bytes;
    }
}

// Al completar exitosamente:
void completar_operacion_atomica(uint32_t query_id) {
    if (socket_storage >= 0) {
        uint32_t marker = htonl(OPERACION_ATOMICA_COMPLETADA);
        send(socket_storage, &marker, sizeof(uint32_t), MSG_NOSIGNAL);
        
        uint32_t query_id_net = htonl(query_id);
        send(socket_storage, &query_id_net, sizeof(uint32_t), MSG_NOSIGNAL);
    }
}


// Función para verificar y manejar estado de desalojo
bool verificar_desalojo_activo(void) {
    pthread_mutex_lock(&mutex_desalojo);
    bool desalojado = desalojar_flag;
    pthread_mutex_unlock(&mutex_desalojo);
    return desalojado;
}

// Macro para logs con query_id
#define LOG_QUERY(level, fmt, ...) \
    do { \
        pthread_mutex_lock(&mutex_query_actual); \
        uint32_t qid = query_actual_id; \
        pthread_mutex_unlock(&mutex_query_actual); \
        log_##level(logger, "[Q%u] " fmt, qid, ##__VA_ARGS__); \
    } while(0)



typedef struct {
    int socket_master;
    uint32_t query_id;
    t_log* logger;
} thread_desalojo_args_t;

void solicitar_pc_para_desalojo(void) {
    pthread_mutex_lock(&mutex_desalojo_sinc);
    
    // ✅ 1. SEÑALIZAR AL WORKER QUE ENVIE EL PC
    desalojo_listo = true;
    pthread_cond_signal(&cond_desalojo_finalizado);
    
    // ✅ 2. ESPERAR A QUE EL WORKER ESTÉ LISTO
    while (!master_esperando_pc) {
        pthread_cond_wait(&cond_desalojo_iniciado, &mutex_desalojo_sinc);
    }
    
    pthread_mutex_unlock(&mutex_desalojo_sinc);
}


// INICIALIZACION
void iniciar_worker(char* config_path, char* log_path, char* worker_id) {
    // Primero inicializar el logger
    iniciar_logger_worker();
    
    // Luego cargar configuración
    config = iniciar_config(config_path);
    if (config == NULL) {
        log_error(logger, "Error fatal: No se pudo cargar la configuración");
        exit(1);
    }
    
    WORKER_ID = strdup(worker_id);
    log_info(logger, "Worker iniciado. ID: %s", WORKER_ID);
    
    // Mostrar propiedades cargadas
    log_info(logger, "=== DEBUG: Propiedades Worker cargadas ===");
    
    char* propiedades[] = {
        "IP_MASTER", "PUERTO_MASTER", "IP_STORAGE", "PUERTO_STORAGE",
        "TAM_MEMORIA", "RETARDO_MEMORIA", "ALGORITMO_REEMPLAZO", 
        "PATH_QUERIES", "LOG_LEVEL", "MODE"
    };
    
    for (int i = 0; i < 10; i++) {
        if (config_has_property(config, propiedades[i])) {
            if (strcmp(propiedades[i], "TAM_MEMORIA") == 0 || 
                strcmp(propiedades[i], "RETARDO_MEMORIA") == 0 ||
                strcmp(propiedades[i], "PUERTO_MASTER") == 0 ||
                strcmp(propiedades[i], "PUERTO_STORAGE") == 0) {
                int valor = config_get_int_value(config, propiedades[i]);
                log_info(logger, "  %s = %d", propiedades[i], valor);
            } else {
                char* valor = config_get_string_value(config, propiedades[i]);
                log_info(logger, "  %s = %s", propiedades[i], valor ? valor : "NULL");
            }
        } else {
            log_info(logger, "  %s = NO ENCONTRADO", propiedades[i]);
        }
    }
    log_info(logger, "=== FIN DEBUG ===");
}

void iniciar_logger_worker(void)
{
    // Usar path relativo en lugar de absoluto
    logger = log_create("worker.log", "Worker", true, LOG_LEVEL_INFO);
    if (logger == NULL) {
        printf("No se pudo crear el logger\n");
        exit(1);
    }
    log_info(logger, "Logger del Worker inicializado");
}

t_config* iniciar_config(char* config_path)
{	
    printf("Archivo de configuración solicitado: %s\n", config_path);
    
    // Obtener directorio actual
    char cwd[1024];
    if (getcwd(cwd, sizeof(cwd)) != NULL) {
        printf("Directorio actual: %s\n", cwd);
    }

    // Intentar abrir el archivo directamente primero
    FILE* archivo_encontrado = fopen(config_path, "r");
    if (archivo_encontrado != NULL) {
        printf("✓ Archivo encontrado en: %s\n", config_path);
        fclose(archivo_encontrado);
        
        t_config* nuevo_config = config_create(config_path);
        if(nuevo_config != NULL){
            printf("Configuración cargada exitosamente desde: %s\n", config_path);
            return nuevo_config;
        }
    }

    // Si no se encuentra, buscar en ubicaciones comunes
    printf("Buscando en ubicaciones alternativas...\n");
    
    char* ubicaciones[] = {
        config_path,
        "./worker1.config",
        "../worker1.config", 
        "../../worker1.config",
        "../../../worker1.config",
        "../../worker/worker1.config",
        "../../../worker/worker1.config",
        "../config/worker1.config",
        "../../config/worker1.config", 
        NULL
    };
    
    for (int i = 0; ubicaciones[i] != NULL; i++) {
        printf("  Probando: %s\n", ubicaciones[i]);
        archivo_encontrado = fopen(ubicaciones[i], "r");
        if (archivo_encontrado != NULL) {
            printf("✓ Archivo encontrado en: %s\n", ubicaciones[i]);
            fclose(archivo_encontrado);
            
            t_config* nuevo_config = config_create(ubicaciones[i]);
            if(nuevo_config != NULL){
                printf("Configuración cargada exitosamente\n");
                return nuevo_config;
            }
        }
    }
    
    fprintf(stderr, "Error: No se pudo encontrar '%s' en ninguna ubicación\n", config_path);
    return NULL;
}

void iniciar_memoria(){
    uint32_t tam_memoria = config_get_int_value(config, "TAM_MEMORIA");
    uint32_t retardo = config_get_int_value(config, "RETARDO_MEMORIA");
    const char* algoritmo = config_get_string_value(config, "ALGORITMO_REEMPLAZO");
    uint32_t tam_pagina = WORKER_BLOCK_SIZE;

    log_info(logger, "Inicializando memoria interna: %u bytes, página=%u, retardo=%u ms, algoritmo=%s", tam_memoria, tam_pagina, retardo, algoritmo);

    memory_init(tam_memoria, tam_pagina, retardo, algoritmo);
}

// Conectar y pedir block size al Storage
int conectar_storage(void) {
    char* ip_storage = config_get_string_value(config, "IP_STORAGE");
    char* puerto_storage_str = config_get_string_value(config, "PUERTO_STORAGE");
    int puerto_storage = atoi(puerto_storage_str);

    log_info(logger, "Intentando conectar al Storage %s:%d", ip_storage, puerto_storage);
    socket_storage = crear_conexion(logger, ip_storage, puerto_storage);
    if (socket_storage == -1) {
        log_error(logger, "No se pudo conectar al Storage");
        return -1;
    }
    log_info(logger, "Conexión con Storage establecida (%d)", socket_storage);
    return 0;
}

int handshake_storage_pedir_blocksize(void) {

    log_info(logger, "Enviando GET_BLOCK_SIZE (100) al Storage con ID: %s", WORKER_ID);

    int cod_op = GET_BLOCK_SIZE;
    int cod_op_network = htonl(cod_op);
    
    ssize_t sent_bytes = send(socket_storage, &cod_op_network, sizeof(int), MSG_NOSIGNAL);
    log_info(logger, "Bytes enviados: %zd", sent_bytes);

    uint32_t tam_id = strlen(WORKER_ID) + 1;
    uint32_t tam_id_network = htonl(tam_id);
    
    sent_bytes = send(socket_storage, &tam_id_network, sizeof(uint32_t), MSG_NOSIGNAL);
    if (sent_bytes <= 0) {
        log_error(logger, "Error al enviar tamaño de ID al Storage");
        return -1;
    }
    
    sent_bytes = send(socket_storage, WORKER_ID, tam_id, MSG_NOSIGNAL);
    if (sent_bytes <= 0) {
        log_error(logger, "Error al enviar ID al Storage");
        return -1;
    }

    log_info(logger, "ID enviado al Storage: %s (%u bytes)", WORKER_ID, tam_id);

    log_info(logger, "Esperando respuesta del Storage...");
    
    int cod_respuesta;
    ssize_t bytes = recv(socket_storage, &cod_respuesta, sizeof(int), MSG_WAITALL);
    
    if (bytes <= 0) {
        log_error(logger, "Error al recibir respuesta del Storage");
        return -1;
    }
    
    cod_respuesta = ntohl(cod_respuesta);
    log_info(logger, "Código de operación recibido del Storage: %d", cod_respuesta);
    
    if (cod_respuesta != BLOCK_SIZE) {
        log_error(logger, "Handshake con Storage falló: esperaba %d (BLOCK_SIZE), recibió %d", 
                 BLOCK_SIZE, cod_respuesta);
        return -1;
    }

    uint32_t block_size_network;
    bytes = recv(socket_storage, &block_size_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes <= 0) {
        log_error(logger, "Error al recibir BLOCK_SIZE del Storage");
        return -1;
    }
    
    uint32_t block_size_recibido = ntohl(block_size_network);
    
    // VERIFICACIÓN CRÍTICA: Storage responde con el tamaño que REALMENTE usa
    log_info(logger, "BLOCK_SIZE recibido del Storage: %u bytes", block_size_recibido);
    
    // USAR EL TAMAÑO REAL - NO EL CONFIGURADO
    WORKER_BLOCK_SIZE = block_size_recibido;
    
    log_info(logger, "Handshake Storage OK. BLOCK_SIZE = %u bytes (valor REAL del Storage)", 
             WORKER_BLOCK_SIZE);

    return 0;
}

// Conectar al Master y enviar ID
int conectar_master(void) {

    char* ip_master = config_get_string_value(config, "IP_MASTER");
    char* puerto_master_str = config_get_string_value(config, "PUERTO_MASTER");
    int puerto_master = atoi(puerto_master_str);

    log_info(logger, "Intentando conectar al Master %s:%d", ip_master, puerto_master);
    socket_master = crear_conexion(logger, ip_master, puerto_master);
    if (socket_master == -1) {
        log_error(logger, "No se pudo conectar al Master");
        return -1;
    }
    log_info(logger, "Conexión con Master establecida (%d)", socket_master);
    return 0;
}

int handshake_master_enviar_id(void) {

    // Enviar HANDSHAKE_WORKER (102) al Master CON EL ID
    op_code cod_op = HANDSHAKE_WORKER;
    log_info(logger, "Enviando handshake al Master: código %d con ID: %s", cod_op, WORKER_ID);
    
    // 1. Enviar código de operación
    ssize_t bytes_sent = send(socket_master, &cod_op, sizeof(op_code), MSG_NOSIGNAL);
    
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar handshake al Master: %s", strerror(errno));
        return -1;
    }
    
    // 2. Enviar el ID del Worker como string
    uint32_t tam_id = strlen(WORKER_ID) + 1; // +1 para el NULL
    uint32_t tam_id_network = htonl(tam_id);
    
    bytes_sent = send(socket_master, &tam_id_network, sizeof(uint32_t), MSG_NOSIGNAL);
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar tamaño de ID al Master");
        return -1;
    }
    
    bytes_sent = send(socket_master, WORKER_ID, tam_id, MSG_NOSIGNAL);
    if (bytes_sent <= 0) {
        log_error(logger, "Error al enviar ID al Master");
        return -1;
    }
    
    log_info(logger, "Handshake enviado al Master con ID: %s (%ld bytes)", WORKER_ID, bytes_sent);

    // Esperar confirmación del Master
    op_code respuesta;
    log_info(logger, "Esperando confirmación del Master...");
    
    ssize_t bytes_recv = recv(socket_master, &respuesta, sizeof(op_code), MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        log_error(logger, "Error al recibir confirmación del Master: %s", strerror(errno));
        return -1;
    }
    
    log_info(logger, "Respuesta recibida del Master: código %d", respuesta);
    
    if (respuesta == CONFIRMATION) {
        log_info(logger, "✓ Confirmación recibida correctamente del Master");
        return 0;
    } else {
        log_error(logger, "✗ Respuesta inesperada del Master: esperaba %d (CONFIRMATION), recibió %d", 
                 CONFIRMATION, respuesta);
        return -1;
    }
}

t_list* recibir_paquete_query(t_log* logger, int socket) {
    log_info(logger, "⏳ Iniciando recepción de paquete query...");
    
    t_list* elementos = list_create();
    
    // 1. Recibir query_id (int) - ✅ CONVERSIÓN network -> host
    int query_id_network;
    ssize_t bytes = recv(socket, &query_id_network, sizeof(int), MSG_WAITALL);
    if (bytes != sizeof(int)) {
        log_error(logger, "Error recibiendo query_id: %zd bytes", bytes);
        list_destroy(elementos);
        return NULL;
    }
    int query_id = ntohl(query_id_network);  // ✅ CONVERSIÓN
    
    int* query_id_ptr = malloc(sizeof(int));
    *query_id_ptr = query_id;
    list_add(elementos, query_id_ptr);
    
    // 2. Recibir pc (int) - ✅ CONVERSIÓN network -> host
    int pc_network;
    bytes = recv(socket, &pc_network, sizeof(int), MSG_WAITALL);
    if (bytes != sizeof(int)) {
        log_error(logger, "Error recibiendo pc: %zd bytes", bytes);
        list_destroy_and_destroy_elements(elementos, free);
        return NULL;
    }
    int pc = ntohl(pc_network);  // ✅ CONVERSIÓN
    
    int* pc_ptr = malloc(sizeof(int));
    *pc_ptr = pc;
    list_add(elementos, pc_ptr);
    
    // 3. Recibir tamaño del path (uint32_t) - ✅ YA ESTABA CORRECTO
    uint32_t tam_path_network;
    bytes = recv(socket, &tam_path_network, sizeof(uint32_t), MSG_WAITALL);
    if (bytes != sizeof(uint32_t)) {
        log_error(logger, "Error recibiendo tam_path: %zd bytes", bytes);
        list_destroy_and_destroy_elements(elementos, free);
        return NULL;
    }
    uint32_t tam_path = ntohl(tam_path_network);
    
    // 4. Recibir el path
    char* path = malloc(tam_path);
    if (!path) {
        log_error(logger, "Error allocando %u bytes para path", tam_path);
        list_destroy_and_destroy_elements(elementos, free);
        return NULL;
    }
    
    bytes = recv(socket, path, tam_path, MSG_WAITALL);
    if (bytes != (ssize_t)tam_path) {
        log_error(logger, "Error recibiendo path: %zd de %u bytes", bytes, tam_path);
        free(path);
        list_destroy_and_destroy_elements(elementos, free);
        return NULL;
    }
    
    list_add(elementos, path);
    
    log_info(logger, "✅ Paquete query recibido: query_id=%d, pc=%d, path=%s", 
             query_id, pc, path);
    
    return elementos;
}

// Placeholder: bucle para recibir mensajes del Master
void bucle_escuchar_master(void) {
    while (1) {
        op_code cod_op;
        ssize_t bytes = recv(socket_master, &cod_op, sizeof(op_code), 0);
        
        if (bytes <= 0) {
            log_warning(logger, "Conexión con Master cerrada o error");
            break;
        }
        
        log_info(logger, "📨 Mensaje recibido del Master: op_code=%d", cod_op);
        
        switch (cod_op) {
            case EJECUTAR_QUERY: {
                t_list* elementos = recibir_paquete_query(logger, socket_master);
                if (!elementos) {
                    log_error(logger, "Error recibiendo paquete de query");
                    break;
                }
                
                t_query query;
                query.id   = *(int*)list_get(elementos, 0);
                query.pc   = *(int*)list_get(elementos, 1);
                query.path = strdup((char*)list_get(elementos, 2));
                
                ejecutar_query(&query);
                
                free(query.path);
                list_destroy_and_destroy_elements(elementos, free);
                break;
            }
            
            case DESALOJAR_QUERY: {
                // ✅ Este caso ya NO debe manejarse aquí
                // El desalojo se maneja en verificar_desalojo_durante_ejecucion
                log_warning(logger, "DESALOJAR_QUERY recibido, pero se maneja en ejecución");
                break;
            }
            
            default:
                log_warning(logger, "Worker ignoró op_code no manejado desde Master: %d", cod_op);
                break;
        }
    }
}


// Función para notificar al Master que se está realizando una lectura
void enviar_notificacion_lectura_master(uint32_t query_id) {
    
    // ✅ VERIFICAR DESALOJO ANTES DE ENVIAR
    pthread_mutex_lock(&mutex_desalojo);
    if (desalojar_flag) {
        pthread_mutex_unlock(&mutex_desalojo);
        log_warning(logger, "[Q%u] ❌ NO se envía notificación de lectura (desalojo activo)", 
                   query_id);
        return;
    }
    pthread_mutex_unlock(&mutex_desalojo);

    log_info(logger, "Notificando lectura al Master - Query %u", query_id);

    // ✅ VERIFICAR DETENCIÓN ANTES DE ENVIAR
    pthread_mutex_lock(&mutex_ejecucion);
    if (detener_query_actual) {
        pthread_mutex_unlock(&mutex_ejecucion);
        log_warning(logger, "[Q%u] NO se envía notificación de lectura (query desalojada)", 
                   query_id);
        return;
    }
    pthread_mutex_unlock(&mutex_ejecucion);
    
    t_paquete* paquete = crear_paquete(MENSAJE_LECTURA, logger);
    
    if (paquete == NULL) {
        log_error(logger, "Error al crear paquete de notificación de lectura");
        return;
    }
    
    // Agregar query_id a la notificación
    agregar_a_paquete(paquete, &query_id, sizeof(uint32_t));
    
    enviar_paquete(paquete, socket_master);
    eliminar_paquete(paquete);
    
    log_info(logger, "Notificación de lectura enviada al Master - Query %u", query_id);
}

void enviar_finalizacion_exitosa_master(uint32_t query_id) {
    log_info(logger, "Enviando finalización exitosa al Master - Query %u", query_id);
    
    t_paquete* paquete = crear_paquete(QUERY_FINALIZADA, logger);
    
    if (paquete == NULL) {
        log_error(logger, "Error al crear paquete de finalización");
        return;
    }
    
    // Agregar mensaje de éxito
    char* mensaje = "Query ejecutada correctamente";
    agregar_a_paquete(paquete, mensaje, strlen(mensaje) + 1);
    
    enviar_paquete(paquete, socket_master);
    eliminar_paquete(paquete);
    
    log_info(logger, "Finalización exitosa enviada al Master - Query %u", query_id);
}

// Función para enviar errores al Master
void enviar_error_a_master(uint32_t query_id, const char* mensaje_error) {
    log_error(logger, "Enviando error al Master - Query %u: %s", query_id, mensaje_error);
    
    t_paquete* paquete = crear_paquete(ERROR_EJECUCION, logger);
    
    if (paquete == NULL) {
        log_error(logger, "Error al crear paquete de error");
        return;
    }
    
    // Agregar mensaje de error
    agregar_a_paquete(paquete, (void*)mensaje_error, strlen(mensaje_error) + 1);
    
    enviar_paquete(paquete, socket_master);
    eliminar_paquete(paquete);
    
    log_info(logger, "Error enviado al Master - Query %u", query_id);
}

void resetear_estado_desalojo(void) {
    pthread_mutex_lock(&mutex_desalojo);
    desalojar_flag = false;
    desalojo_solicitado = 0;
    pthread_mutex_unlock(&mutex_desalojo);
    
    log_info(logger, "✅ Estado de desalojo reseteado");
}

// Función para pausar la ejecución cuando se detecta desalojo
void pausar_ejecucion_por_desalojo(void) {
    pthread_mutex_lock(&mutex_desalojo);
    bool pausar = desalojar_flag;
    pthread_mutex_unlock(&mutex_desalojo);
    
    while (pausar) {
        usleep(100000); // 100ms
        pthread_mutex_lock(&mutex_desalojo);
        pausar = desalojar_flag;
        pthread_mutex_unlock(&mutex_desalojo);
    }
}

// Ejecutar Query
void ejecutar_query(t_query* q) {
    // ✅ INICIALIZACIÓN SIMPLE - SIN DESALOJO
    current_pc = q->pc;
    query_en_ejecucion = true;
    query_actual_id = q->id;
    
    log_info(logger, "════════════════════════════════════════════════════════════");
    log_info(logger, "🚀 INICIANDO EJECUCIÓN DE QUERY %u", q->id);
    log_info(logger, "   PC inicial: %u", q->pc);
    log_info(logger, "   Path: %s", q->path);
    log_info(logger, "════════════════════════════════════════════════════════════");
    
    FILE* archivo = fopen(q->path, "r");
    if (!archivo) {
        log_error(logger, "❌ Error al abrir archivo de query: %s", q->path);
        enviar_error_a_master(q->id, "No se pudo abrir archivo de query");
        query_en_ejecucion = false;
        free(q->path);
        free(q);
        return;
    }
    
    char linea[512];
    uint32_t pc_actual = q->pc;
    
    // Posicionar en PC inicial
    if (q->pc > 0) {
        for (uint32_t i = 0; i < q->pc; i++) {
            if (!fgets(linea, sizeof(linea), archivo)) break;
        }
    }
    
    // ✅ BUCLE SIMPLE - SIN VERIFICACIONES CONSTANTES
    while (fgets(linea, sizeof(linea), archivo)) {
        // Solo verificar desalojo una vez por instrucción
        if (hay_desalojo_pendiente()) {
            log_warning(logger, "[Q%u] ⏸️  DESALOJO solicitado - deteniendo", q->id);
            break;
        }
        
        linea[strcspn(linea, "\n")] = 0;
        
        log_info(logger, "## Query %u: Line %u [PC=%u] - %s", 
                 q->id, pc_actual + 1, pc_actual, linea);
        
        current_pc = pc_actual;
        
        // ✅ EJECUTAR SIN COMPLICACIONES - usa la función existente
        bool resultado = ejecutar_instruccion(q->id, linea, pc_actual);
        
        if (!resultado || detener_query_actual) { 
            break;
        }
        
        pc_actual++;
    }
    
    fclose(archivo);
    
    // ✅ ENVIAR END SI SE COMPLETÓ (no si fue desalojada)
    if (!hay_desalojo_pendiente() && !detener_query_actual) {
        log_info(logger, "[Q%u] ✅ QUERY COMPLETADA - Enviando END", q->id);
        ejecutar_END(q->id);
    }
    
    query_en_ejecucion = false;
    query_actual_id = 0;
    
    // Liberar memoria
    free(q->path);
    free(q);
    
    log_info(logger, "[Q%u] Ejecución finalizada", q->id);
}

// Cleanup
void finalizar_worker(void) {
    if (socket_master != -1) liberar_conexion(socket_master);
    if (socket_storage != -1) liberar_conexion(socket_storage);

    memory_destroy();

    if (config) config_destroy(config);
    if (logger) log_destroy(logger);
    if (WORKER_ID) free(WORKER_ID);    
}


bool recibir_respuesta_storage_simple(t_log* logger, int socket) {
    int respuesta_network;
    ssize_t bytes_recv = recv(socket, &respuesta_network, sizeof(int), MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        log_error(logger, "Error al recibir respuesta del Storage");
        return false;
    }

    int respuesta = ntohl(respuesta_network);
    
    log_info(logger, "Respuesta recibida del Storage: código %d (network: %d)", respuesta, respuesta_network);
    
    // Aceptar 209 (OP_OK) y 210 (OP_ERROR) según conexion.h
    if (respuesta == OP_OK || respuesta == 209) {  // 209 es el OP_OK del Storage
        log_info(logger, "Operación exitosa en Storage (código: %d)", respuesta);
        return true;
    } else if (respuesta == OP_ERROR || respuesta == 210) {
        log_error(logger, "Operación falló en Storage (código: %d)", respuesta);
        return false;
    } else {
        log_error(logger, "Código de respuesta desconocido: %d (esperaba %d, %d, %d o %d)", 
                 respuesta, 209, OP_OK, 210, OP_ERROR);
        return false;
    }
}

// Nuevo: Señalizar al Storage que la operación fue interrumpida
void completar_operacion_interrumpida(uint32_t query_id) {
    if (socket_storage >= 0) {
        log_info(logger, "[Q%u] Enviando interrupción de op. atómica al Storage", query_id);
        uint32_t marker = htonl(OPERACION_ATOMICA_INTERRUMPIDA); // Usar la macro definida
        send(socket_storage, &marker, sizeof(uint32_t), MSG_NOSIGNAL);

        uint32_t query_id_net = htonl(query_id);
        send(socket_storage, &query_id_net, sizeof(uint32_t), MSG_NOSIGNAL);

        log_info(logger, "[Q%u] Interrupción de op. atómica enviada", query_id);
    }
}


// Función para recibir página del Storage (para READ/WRITE)
t_buffer* recibir_pagina_storage(t_log* logger, int socket) {
    // Recibir código de operación (BLOQUEANTE)
    int cod_op_network;
    ssize_t bytes_recv = recv(socket, &cod_op_network, sizeof(int), MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        log_error(logger, "Error recibiendo código OP del Storage: %s", strerror(errno));
        return NULL;
    }
    
    int cod_op = ntohl(cod_op_network);
    log_info(logger, "Storage respondió con código: %d", cod_op);
    
    if (cod_op == OP_DESALOJO_STORAGE) {
        log_warning(logger, "[Q%u] 🚨 Storage solicitó Desalojo (código %d)", query_actual_id, cod_op);

        // 1. Notificar al Master que el Worker puede ser desalojado
        desalojo_solicitado = true;

        completar_operacion_interrumpida(query_actual_id);

        pthread_mutex_lock(&mutex_ejecucion);
        detener_query_actual = true;
        pthread_mutex_unlock(&mutex_ejecucion);
        
        return NULL;
    }
    if (cod_op == OP_ERROR || cod_op == 210) {
        log_warning(logger, "Storage respondió con error");
        return NULL;
    }
    
    if (cod_op != OP_OK && cod_op != 209) {
        log_error(logger, "Código OP inesperado: %d", cod_op);
        return NULL;
    }
    
    // Recibir tamaño del buffer (BLOQUEANTE)
    uint32_t size_network;
    bytes_recv = recv(socket, &size_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        log_error(logger, "Error recibiendo tamaño del buffer");
        return NULL;
    }
    
    uint32_t size = ntohl(size_network);
    log_info(logger, "Tamaño de página: %u bytes", size);
    
    // Validar tamaño
    if (size > WORKER_BLOCK_SIZE) {
        log_warning(logger, "Tamaño %u > BLOCK_SIZE %u, usando BLOCK_SIZE", 
                   size, WORKER_BLOCK_SIZE);
        size = WORKER_BLOCK_SIZE;
    }
    
    if (size == 0) {
        log_warning(logger, "Storage devolvió tamaño 0 - página vacía");
        t_buffer* buffer = malloc(sizeof(t_buffer));
        buffer->size = 0;
        buffer->stream = NULL;
        return buffer;
    }
    
    // Allocar buffer
    t_buffer* buffer = malloc(sizeof(t_buffer));
    if (!buffer) {
        log_error(logger, "Error allocando buffer");
        return NULL;
    }
    
    buffer->size = size;
    buffer->stream = malloc(size);
    
    if (!buffer->stream) {
        log_error(logger, "Error allocando stream");
        free(buffer);
        return NULL;
    }
    
    // Recibir datos (BLOQUEANTE - CRUCIAL)
    bytes_recv = recv(socket, buffer->stream, size, MSG_WAITALL);
    
    if (bytes_recv != (ssize_t)size) {
        log_error(logger, "Error recibiendo datos: %zd de %u bytes (error: %s)", 
                 bytes_recv, size, strerror(errno));
        free(buffer->stream);
        free(buffer);
        return NULL;
    }
    
    log_info(logger, "✅ Página recibida: %u bytes", size);
    return buffer;
}

// Nueva función (en queryHelper.c) para notificar al Master
void enviar_solicitud_desalojo_a_master(uint32_t query_id) {
    log_info(logger, "Enviando solicitud de desalojo al Master - Query %u", query_id);
    t_paquete* paquete = crear_paquete(SOLICITUD_DESALOJO, logger); // Asumo SOLICITUD_DESALOJO = 104
    
    // Agregar query_id
    agregar_a_paquete(paquete, &query_id, sizeof(uint32_t));
    
    enviar_paquete(paquete, socket_master);
    eliminar_paquete(paquete);
}