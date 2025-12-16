#include "worker.h"

// Declaración de variables para threads
pthread_t hilo_escucha_master;
bool worker_activo = true;

// Prototipos
void* thread_escucha_master(void* arg);
void manejador_senal(int signum);


// Función para el thread de escucha del Master
void* thread_escucha_master(void* arg) {
    (void)arg;
    
    log_info(logger, "🎧 Iniciando thread de escucha del Master...");
    
    // Configurar socket para timeout
    struct timeval timeout;
    timeout.tv_sec = 1;
    timeout.tv_usec = 0;
    setsockopt(socket_master, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    
    while (worker_activo) {
        op_code cod_op;
        ssize_t bytes = recv(socket_master, &cod_op, sizeof(op_code), MSG_WAITALL);
        
        if (bytes <= 0) {
            if (bytes == 0) {
                log_warning(logger, "❌ Master cerró la conexión");
                break;
            } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
                // Timeout, continuar
                continue;
            } else {
                log_error(logger, "❌ Error en recv() del Master: %s", strerror(errno));
                break;
            }
        }
        
        log_info(logger, "📨 Mensaje recibido del Master: op_code=%d", cod_op);
        
        switch (cod_op) {
            case EJECUTAR_QUERY: {
                log_info(logger, "🚀 Recibiendo QUERY para ejecutar...");
                
                // Recibir query_id (uint32_t)
                uint32_t query_id_net;
                bytes = recv(socket_master, &query_id_net, sizeof(uint32_t), MSG_WAITALL);
                if (bytes <= 0) break;
                uint32_t query_id = ntohl(query_id_net);
                
                // Recibir pc (uint32_t)
                uint32_t pc_net;
                bytes = recv(socket_master, &pc_net, sizeof(uint32_t), MSG_WAITALL);
                if (bytes <= 0) break;
                uint32_t pc = ntohl(pc_net);
                
                // Recibir tamaño del path
                uint32_t path_len_net;
                bytes = recv(socket_master, &path_len_net, sizeof(uint32_t), MSG_WAITALL);
                if (bytes <= 0) break;
                uint32_t path_len = ntohl(path_len_net);
                
                // Validar tamaño
                if (path_len == 0 || path_len > 4096) {
                    log_error(logger, "❌ Tamaño de path inválido: %u", path_len);
                    break;
                }
                
                // Recibir path
                char* path = malloc(path_len);
                if (!path) {
                    log_error(logger, "❌ Error de memoria para path");
                    break;
                }
                
                bytes = recv(socket_master, path, path_len, MSG_WAITALL);
                if (bytes <= 0) {
                    free(path);
                    break;
                }
                
                // Crear y ejecutar query
                t_query* query = malloc(sizeof(t_query));
                query->id = query_id;
                query->pc = pc;
                query->path = path;
                
                log_info(logger, "════════════════════════════════════════");
                log_info(logger, "📋 QUERY RECIBIDA DEL MASTER");
                log_info(logger, "   ID:   %u", query_id);
                log_info(logger, "   PC:   %u", pc);
                log_info(logger, "   Path: %s", path);
                log_info(logger, "════════════════════════════════════════");
                
                // Ejecutar en el thread principal (o crear thread)
                ejecutar_query(query);
                
                // Liberar después de usar (la query se maneja internamente)
                // NOTA: No liberar aquí si ejecutar_query usa los datos
                break;
            }
            
            case DESALOJAR_QUERY: {
                log_warning(logger, "🚨 Recibida señal DESALOJAR_QUERY");
                
                // Recibir query_id a desalojar
                uint32_t query_id_desalojo_net;
                bytes = recv(socket_master, &query_id_desalojo_net, sizeof(uint32_t), MSG_WAITALL);
                if (bytes <= 0) break;
                uint32_t query_id_desalojo = ntohl(query_id_desalojo_net);
                
                log_warning(logger, "   Query a desalojar: %u", query_id_desalojo);
                
                // Manejar desalojo
                manejar_desalojo_sincrono();
                break;
            }
            
            default:
                log_warning(logger, "⚠️ Código de operación no manejado: %d", cod_op);
                break;
        }
    }
    
    log_info(logger, "🎧 Thread de escucha del Master finalizado");
    return NULL;
}


int main(int argc, char* argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Uso: %s <config_path> <WORKER_ID>\n", argv[0]);
        fprintf(stderr, "Ejemplo: ./worker worker.config 1\n");
        fprintf(stderr, "Ejemplo: ./worker ../worker.config 2\n");
        fprintf(stderr, "Ejemplo: ./worker ../../worker/worker.config 3\n");
        return EXIT_FAILURE;
    }

    char* cfg = argv[1];
    char* id  = argv[2];

    printf("Iniciando Worker %s...\n", id);
    printf("Archivo de configuración solicitado: %s\n", cfg);
    
    // Mostrar directorio actual
    char cwd[1024];
    if (getcwd(cwd, sizeof(cwd)) != NULL) {
        printf("Directorio actual: %s\n", cwd);
    }

    saludar("worker");

    // Inicializar logger primero con nivel por defecto
    printf("Inicializando logger...\n");
    logger = log_create("worker.log", "Worker", true, LOG_LEVEL_INFO);
    if (logger == NULL) {
        printf("ERROR: No se pudo crear el logger\n");
        return EXIT_FAILURE;
    }
    log_info(logger, "Logger inicializado - Worker ID: %s", id);

    // Cargar configuración con búsqueda dinámica
    printf("Cargando configuración...\n");
    config = iniciar_config(cfg);
    if (config == NULL) {
        log_error(logger, "ERROR: No se pudo cargar la configuración");
        finalizar_worker();
        return EXIT_FAILURE;
    }

    // Ahora inicializar el worker completo con la configuración cargada
    printf("Inicializando worker...\n");
    iniciar_worker(cfg, "worker.log", id);

    // Inicializar sistema de desalojo
    printf("Inicializando sistema de desalojo...\n");
    inicializar_sistema_desalojo_worker();

    // Configurar manejador de señales
    signal(SIGINT, manejador_senal);
    signal(SIGTERM, manejador_senal);

    printf("=== INICIANDO CONEXIONES ===\n");

    // 1. Conectar al Storage
    printf("Paso 1: Conectando a Storage...\n");
    log_info(logger, "Conectando a Storage...");
    if (conectar_storage() != 0) {
        printf("ERROR: No se pudo conectar al Storage\n");
        log_error(logger, "No se pudo conectar al Storage");
        finalizar_worker();
        return EXIT_FAILURE;
    }
    printf("✓ Conexión con Storage exitosa\n");
    log_info(logger, "Conexión con Storage establecida");

    // 2. Handshake con Storage
    printf("Paso 2: Handshake con Storage...\n");
    log_info(logger, "Realizando handshake con Storage...");
    if (handshake_storage_pedir_blocksize() != 0) {
        printf("ERROR: Handshake con Storage falló\n");
        log_error(logger, "Handshake con Storage falló");
        finalizar_worker();
        return EXIT_FAILURE;
    }
    printf("✓ Handshake con Storage exitoso\n");
    log_info(logger, "Handshake con Storage exitoso - BLOCK_SIZE: %u", WORKER_BLOCK_SIZE);

    // 3. Inicializar memoria
    printf("Paso 3: Inicializando memoria...\n");
    log_info(logger, "Inicializando memoria interna...");
    iniciar_memoria();
    printf("✓ Memoria inicializada\n");
    log_info(logger, "Memoria interna inicializada");

    // 4. Conectar al Master
    printf("Paso 4: Conectando a Master...\n");
    log_info(logger, "Conectando a Master...");
    if (conectar_master() != 0) {
        printf("ERROR: No se pudo conectar al Master\n");
        log_error(logger, "No se pudo conectar al Master");
        finalizar_worker();
        return EXIT_FAILURE;
    }
    printf("✓ Conexión con Master exitosa\n");
    log_info(logger, "Conexión con Master establecida");

    // 5. Handshake con Master
    printf("Paso 5: Handshake con Master...\n");
    log_info(logger, "Realizando handshake con Master...");
    if (handshake_master_enviar_id() != 0) {
        printf("ERROR: Handshake con Master falló\n");
        log_error(logger, "Handshake con Master falló");
        finalizar_worker();
        return EXIT_FAILURE;
    }
    printf("✓ Handshake con Master exitoso\n");
    log_info(logger, "Handshake con Master exitoso");

    printf("=== TODAS LAS CONEXIONES ESTABLECIDAS ===\n");
    log_info(logger, "=== TODAS LAS CONEXIONES ESTABLECIDAS ===");
    log_info(logger, "Worker %s listo para recibir queries", id);
    
    // 6. Crear thread para escuchar al Master
    printf("Creando thread de escucha del Master...\n");
    log_info(logger, "Creando thread de escucha del Master...");
    
    if (pthread_create(&hilo_escucha_master, NULL, thread_escucha_master, NULL) != 0) {
        log_error(logger, "❌ Error creando thread de escucha");
        finalizar_worker();
        return EXIT_FAILURE;
    }
    
    // 7. Mantener el main vivo
    printf("Worker activo. Presione Ctrl+C para salir...\n");
    log_info(logger, "Worker activo - Esperando queries...");
    
    // Loop principal simple
    while (worker_activo) {
        // Pequeña pausa
        sleep(1);
        
        // Verificar conexiones periódicamente
        static int check_counter = 0;
        if (++check_counter % 10 == 0) {
            log_debug(logger, "Verificación periódica de conexiones...");
            
            // Verificar conexión con Master
            char test_byte;
            ssize_t test_result = recv(socket_master, &test_byte, 1, MSG_DONTWAIT | MSG_PEEK);
            if (test_result == 0) {
                log_error(logger, "❌ Conexión con Master perdida");
                worker_activo = false;
            }
            
            // Verificar conexión con Storage
            test_result = recv(socket_storage, &test_byte, 1, MSG_DONTWAIT | MSG_PEEK);
            if (test_result == 0) {
                log_error(logger, "❌ Conexión con Storage perdida");
                worker_activo = false;
            }
        }
    }

    // 8. Limpiar
    printf("Finalizando worker...\n");
    log_info(logger, "Finalizando worker...");
    
    worker_activo = false;
    
    // Esperar thread (con timeout)
    void* thread_retval;
    struct timespec timeout;
    clock_gettime(CLOCK_REALTIME, &timeout);
    timeout.tv_sec += 2; // 2 segundos de timeout
    
    if (pthread_timedjoin_np(hilo_escucha_master, &thread_retval, &timeout) != 0) {
        log_warning(logger, "Thread de escucha no terminó en tiempo, cancelando...");
        pthread_cancel(hilo_escucha_master);
    }
    
    finalizar_worker();
    
    printf("Worker finalizado correctamente\n");
    return EXIT_SUCCESS;
}

// Manejador de señales
void manejador_senal(int signum) {
    printf("\nRecibida señal %d. Finalizando worker...\n", signum);
    log_info(logger, "Señal %d recibida - Finalizando worker", signum);
    worker_activo = false;
}