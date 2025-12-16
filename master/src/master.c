#include "master.h"
#include <cliente.h>
#include <server.h>

// VARIABLES GLOBALES
t_log* logger = NULL;
t_config_master* config_global = NULL;
t_list* lista_queries_ready = NULL;
t_list* lista_workers = NULL;
t_queue* cola_queries_ready = NULL;
int contador_query_id = 1;
int contador_worker_id = 0;
pthread_mutex_t mutex_queries;
pthread_mutex_t mutex_workers;
pthread_mutex_t mutex_planificacion;
pthread_t hilo_aging;
bool sistema_activo = true;
t_list* lista_todas_queries = NULL;  // Lista para todas las queries
t_list* lista_queries_desalojadas = NULL;
pthread_mutex_t mutex_desalojadas;
bool pausa_workers_activa[MAX_WORKERS] = {false};
t_contexto_desalojo contextos_desalojo[MAX_WORKERS];



// FUNCIONES AUXILIARES

void inicializar_contextos_desalojo(void) {
    for (int i = 0; i < MAX_WORKERS; i++) {
        contextos_desalojo[i].worker_id = i + 1;
        contextos_desalojo[i].query_id = -1;
        contextos_desalojo[i].pc_guardado = 0;
        contextos_desalojo[i].estado = DESALOJO_IDLE;
        contextos_desalojo[i].pc_valido = false;
        pthread_mutex_init(&contextos_desalojo[i].mutex, NULL);
        pthread_cond_init(&contextos_desalojo[i].cond_pc_recibido, NULL);
    }
}

// Función para esperar pasivamente
void esperar_condicion(pthread_cond_t* cond, pthread_mutex_t* mutex) {
    pthread_mutex_lock(mutex);
    pthread_cond_wait(cond, mutex);
    pthread_mutex_unlock(mutex);
}

// Función para verificar si un worker está pausado
bool esta_worker_pausado(int worker_id) {
    int worker_index = worker_id - 1;
    
    if (worker_index < 0 || worker_index >= MAX_WORKERS) {
        return false;
    }
    
    pthread_mutex_lock(&mutex_pausa_worker_thread);
    bool pausado = pausa_workers_activa[worker_index];
    pthread_mutex_unlock(&mutex_pausa_worker_thread);
    
    return pausado;
}


// Función de comparación para ordenar por prioridad
int comparar_prioridad_queries(t_query* q1, t_query* q2) {
    if (q1->prioridad < q2->prioridad) return -1;  // q1 tiene mayor prioridad
    if (q1->prioridad > q2->prioridad) return 1;   // q2 tiene mayor prioridad
    
    // Si tienen la misma prioridad, comparar por tiempo de ingreso (FIFO)
    if (q1->tiempo_ingreso_ready < q2->tiempo_ingreso_ready) return -1;
    if (q1->tiempo_ingreso_ready > q2->tiempo_ingreso_ready) return 1;
    
    return 0;
}

// Versión SIN LOCK - usar solo cuando ya se tiene el mutex
t_query* buscar_query_por_id_unsafe(int query_id) {
    for (int i = 0; i < list_size(lista_todas_queries); i++) {
        t_query* query = list_get(lista_todas_queries, i);
        if (query->query_id == query_id) {
            return query;
        }
    }
    return NULL;
}


void guardar_query_desalojada(t_worker* worker) {
    if (!worker->ocupado || worker->query_actual == -1) return;
    
    pthread_mutex_lock(&mutex_queries);
    t_query* query = buscar_query_por_id_unsafe(worker->query_actual);
    
    if (query != NULL) {
        pthread_mutex_lock(&mutex_desalojadas);
        
        // Crear estructura para guardar contexto
        t_query_desalojada* contexto = malloc(sizeof(t_query_desalojada));
        contexto->query = query;
        contexto->pc_guardado = query->pc;  // Guardar PC actual
        contexto->timestamp_desalojo = time(NULL);
        
        list_add(lista_queries_desalojadas, contexto);
        
        log_info(logger, "💾 Guardado contexto desalojo - Query %d, PC=%d", 
                 query->query_id, query->pc);
        
        pthread_mutex_unlock(&mutex_desalojadas);
    }
    
    pthread_mutex_unlock(&mutex_queries);
}


void verificar_desalojo_por_aging(void) {
    log_info(logger, "🔍 Verificando desalojo por aging...");
    
    LOCK_QUERIES();
    
    // Obtener la query con mayor prioridad (menor número) en READY
    t_query* query_mayor_prioridad = NULL;
    for (int i = 0; i < list_size(lista_queries_ready); i++) {
        t_query* q = list_get(lista_queries_ready, i);
        if (q->estado == QUERY_READY) {
            if (query_mayor_prioridad == NULL || q->prioridad < query_mayor_prioridad->prioridad) {
                query_mayor_prioridad = q;
            }
        }
    }
    
    if (query_mayor_prioridad == NULL) {
        log_info(logger, "⏸️ No hay queries en READY para desalojo por aging");
        UNLOCK_QUERIES();
        return;
    }
    
    log_info(logger, "📍 Query con mayor prioridad en READY: ID=%d, prioridad=%d",
             query_mayor_prioridad->query_id, query_mayor_prioridad->prioridad);
    
    UNLOCK_QUERIES();
    
    // Buscar si hay alguna query en ejecución con menor prioridad
    LOCK_WORKERS();
    
    t_worker* worker_a_desalojar = NULL;
    t_query* query_a_desalojar = NULL;
    int peor_prioridad = -1;
    
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* worker = list_get(lista_workers, i);
        if (worker->ocupado && worker->conectado && worker->query_actual != -1) {
            t_query* query_exec = buscar_query_por_id(worker->query_actual);
            if (query_exec != NULL && query_exec->estado == QUERY_EXEC) {
                // Buscar la PEOR prioridad (mayor número)
                if (peor_prioridad == -1 || query_exec->prioridad > peor_prioridad) {
                    peor_prioridad = query_exec->prioridad;
                    worker_a_desalojar = worker;
                    query_a_desalojar = query_exec;
                }
            }
        }
    }
    
    if (worker_a_desalojar != NULL && query_a_desalojar != NULL &&
        query_mayor_prioridad->prioridad < query_a_desalojar->prioridad) {
        
        log_info(logger, "🚨 Aging: Query %d (prioridad=%d) > Query %d en ejecución (prioridad=%d)",
                 query_mayor_prioridad->query_id, query_mayor_prioridad->prioridad,
                 query_a_desalojar->query_id, query_a_desalojar->prioridad);
        
        // ⚠️ CRÍTICO: Guardar contexto ANTES de desalojar
        LOCK_DESALOJADAS();
        t_query_desalojada* contexto = malloc(sizeof(t_query_desalojada));
        if (contexto) {
            contexto->query = query_a_desalojar;
            contexto->pc_guardado = query_a_desalojar->pc;
            contexto->timestamp_desalojo = time(NULL);
            
            list_add(lista_queries_desalojadas, contexto);
            log_info(logger, "💾 Guardado contexto desalojo - Query %d, PC=%d", 
                     query_a_desalojar->query_id, query_a_desalojar->pc);
        }
        UNLOCK_DESALOJADAS();
        
        // ⚠️ LIBERAR LOCKS ANTES DE DESALOJAR (evitar deadlock)
        UNLOCK_WORKERS();
        
        // Desalojar la query de menor prioridad
        desalojar_query_de_worker(worker_a_desalojar, "AGING");
        
        // Forzar planificación inmediata
        planificar_siguiente_query();
    } else {
        log_info(logger, "⏸️ No se requiere desalojo: queries en ejecución tienen mayor o igual prioridad");
        UNLOCK_WORKERS();
    }
}

void* proceso_aging(void* args) {
    (void)args;
    log_info(logger, "Proceso de aging iniciado");
    
    while (sistema_activo) {
        usleep(config_global->tiempo_aging * 1000);
        
        bool hubo_cambios = false;
        
        // Aplicar aging a queries en READY
        LOCK_QUERIES();
        
        for (int i = 0; i < list_size(lista_queries_ready); i++) {
            t_query* query = list_get(lista_queries_ready, i);
            
            if (query->estado == QUERY_READY) {
                // Incrementar contador de ciclos
                query->ciclos_en_ready++;
                
                // Aplicar aging cada X ciclos (configurable)
                if (query->ciclos_en_ready >= 3) {  // Cada 3 ciclos de aging
                    if (query->prioridad > 0) {
                        int prioridad_anterior = query->prioridad;
                        query->prioridad--;
                        query->ciclos_en_ready = 0;
                        hubo_cambios = true;
                        
                        log_info(logger, "──────────────────────────────────────");
                        log_info(logger, "         AGING APLICADO               ");
                        log_info(logger, "──────────────────────────────────────");
                        log_info(logger, " Query ID:  %-27d ", query->query_id);
                        log_info(logger, " Prioridad: %d -> %-21d ", 
                                prioridad_anterior, query->prioridad);
                        log_info(logger, "└─────────────────────────────────────");
                    }
                }
            }
        }
        
        UNLOCK_QUERIES();
        
        // Si hubo cambios, verificar si ahora hay queries que merezcan desalojo
        if (hubo_cambios) {
            log_info(logger, "🔄 Aging: Reordenando y verificando prioridades...");
            
            // Ordenar lista de READY por prioridad (menor número = mayor prioridad)
            LOCK_QUERIES();
            list_sort(lista_queries_ready, (void*)comparar_prioridad_queries);
            UNLOCK_QUERIES();
            
            // Verificar si ahora hay queries en READY con mayor prioridad que las en ejecución
            verificar_desalojo_por_aging();
        }
    }
    
    log_info(logger, "Proceso de aging finalizado");
    return NULL;
}

t_query* obtener_query_mayor_prioridad(void) {
    if (list_is_empty(lista_queries_ready)) {
        return NULL;
    }
    
    t_query* query_mayor = NULL;
    int index_mayor = -1;
    int mayor_prioridad = 999999;
   
    // Buscar la query con MENOR número (mayor prioridad)
    // En caso de empate, se toma la primera (orden de llegada)
    for (int i = 0; i < list_size(lista_queries_ready); i++) {
        t_query* query = list_get(lista_queries_ready, i);
        
        if (query->estado == QUERY_READY && query->prioridad < mayor_prioridad) {
            mayor_prioridad = query->prioridad;
            query_mayor = query;
            index_mayor = i;
        }
    }
    
    if (query_mayor != NULL && index_mayor != -1) {
        list_remove(lista_queries_ready, index_mayor);
    }
    
    return query_mayor;
}

void actualizar_prioridad_query(t_query* query, int nueva_prioridad) {
    int prioridad_anterior = query->prioridad;
    query->prioridad = nueva_prioridad;
    
    logging_cambio_prioridad(query->query_id, prioridad_anterior, nueva_prioridad);
}


uint32_t ejecutar_desalojo_sincronico(t_worker* worker, int query_id, const char* motivo) {
    if (!worker || !worker->conectado || worker->socket_worker < 0) {
        log_error(logger, "❌ Worker inválido para desalojo");
        return 0;
    }
    
    int worker_index = worker->worker_id - 1;
    if (worker_index < 0 || worker_index >= MAX_WORKERS) {
        log_error(logger, "❌ Índice de worker inválido: %d", worker_index);
        return 0;
    }
    
    t_contexto_desalojo* ctx = &contextos_desalojo[worker_index];
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 0: PREPARAR CONTEXTO
    // ─────────────────────────────────────────────────────────────────────
    pthread_mutex_lock(&ctx->mutex);
    ctx->query_id = query_id;
    ctx->pc_guardado = 0;
    ctx->estado = DESALOJO_INICIADO;
    ctx->pc_valido = false;
    pthread_mutex_unlock(&ctx->mutex);
    
    log_warning(logger, "════════════════════════════════════════════════════════");
    log_warning(logger, "🚨 INICIANDO DESALOJO SÍNCRONO");
    log_warning(logger, "   Worker:  %d", worker->worker_id);
    log_warning(logger, "   Query:   %d", query_id);
    log_warning(logger, "   Motivo:  %s", motivo);
    log_warning(logger, "════════════════════════════════════════════════════════");
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 1: ENVIAR SEÑAL DE DESALOJO
    // ─────────────────────────────────────────────────────────────────────
    uint32_t op_desalojo = htonl(OP_DESALOJAR_QUERY);
    ssize_t bytes_sent = send(worker->socket_worker, &op_desalojo, sizeof(uint32_t), MSG_NOSIGNAL);
    
    if (bytes_sent != sizeof(uint32_t)) {
        log_error(logger, "❌ Error enviando señal de desalojo: %zd bytes", bytes_sent);
        pthread_mutex_lock(&ctx->mutex);
        ctx->estado = DESALOJO_IDLE;
        pthread_mutex_unlock(&ctx->mutex);
        return 0;
    }
    
    // Enviar query_id para que el worker sepa qué query desalojar
    uint32_t query_id_net = htonl(query_id);
    bytes_sent = send(worker->socket_worker, &query_id_net, sizeof(uint32_t), MSG_NOSIGNAL);
    
    if (bytes_sent != sizeof(uint32_t)) {
        log_error(logger, "❌ Error enviando query_id de desalojo");
        return 0;
    }
    
    log_info(logger, "✅ Señal DESALOJAR_QUERY enviada al Worker %d", worker->worker_id);
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 2: ESPERAR ACK DE DESALOJO DEL WORKER
    // ─────────────────────────────────────────────────────────────────────
    pthread_mutex_lock(&ctx->mutex);
    ctx->estado = DESALOJO_ESPERANDO_PC;
    pthread_mutex_unlock(&ctx->mutex);
    
    // Configurar socket para lectura bloqueante con timeout
    struct timeval timeout_recv;
    timeout_recv.tv_sec = 5;  // 5 segundos timeout
    timeout_recv.tv_usec = 0;
    setsockopt(worker->socket_worker, SOL_SOCKET, SO_RCVTIMEO, &timeout_recv, sizeof(timeout_recv));
    
    // Esperar ACK_DESALOJO
    uint32_t ack_desalojo_net;
    ssize_t bytes_recv = recv(worker->socket_worker, &ack_desalojo_net, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv != sizeof(uint32_t)) {
        log_error(logger, "❌ Error recibiendo ACK_DESALOJO: %zd bytes (errno=%d)", bytes_recv, errno);
        pthread_mutex_lock(&ctx->mutex);
        ctx->estado = DESALOJO_IDLE;
        pthread_mutex_unlock(&ctx->mutex);
        return 0;
    }
    
    uint32_t ack_desalojo = ntohl(ack_desalojo_net);
    if (ack_desalojo != OP_ACK_DESALOJO) {
        log_error(logger, "❌ ACK inválido recibido: %u (esperado: %d)", ack_desalojo, OP_ACK_DESALOJO);
        return 0;
    }
    
    log_info(logger, "✅ ACK_DESALOJO recibido del Worker %d", worker->worker_id);
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 3: RECIBIR PC DEL WORKER
    // ─────────────────────────────────────────────────────────────────────
    
    // Primero recibir el código de operación OP_PC_DESALOJADO
    uint32_t op_pc_net;
    bytes_recv = recv(worker->socket_worker, &op_pc_net, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv != sizeof(uint32_t)) {
        log_error(logger, "❌ Error recibiendo OP_PC_DESALOJADO: %zd bytes", bytes_recv);
        return 0;
    }
    
    uint32_t op_pc = ntohl(op_pc_net);
    if (op_pc != OP_PC_DESALOJADO) {
        log_error(logger, "❌ Código de operación inválido: %u (esperado: %d)", op_pc, OP_PC_DESALOJADO);
        return 0;
    }
    
    // Ahora recibir el valor del PC
    uint32_t pc_network;
    bytes_recv = recv(worker->socket_worker, &pc_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv != sizeof(uint32_t)) {
        log_error(logger, "❌ Error recibiendo PC: %zd bytes", bytes_recv);
        pthread_mutex_lock(&ctx->mutex);
        ctx->estado = DESALOJO_IDLE;
        pthread_mutex_unlock(&ctx->mutex);
        return 0;
    }
    
    uint32_t pc_recibido = ntohl(pc_network);
    
    log_info(logger, "✅ PC recibido del Worker %d: %u", worker->worker_id, pc_recibido);
    
    // Guardar PC en contexto
    pthread_mutex_lock(&ctx->mutex);
    ctx->pc_guardado = pc_recibido;
    ctx->pc_valido = true;
    ctx->estado = DESALOJO_PC_RECIBIDO;
    pthread_cond_signal(&ctx->cond_pc_recibido);
    pthread_mutex_unlock(&ctx->mutex);
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 4: ENVIAR ACK DE PC RECIBIDO
    // ─────────────────────────────────────────────────────────────────────
    uint32_t ack_pc = htonl(OP_ACK_PC_RECIBIDO);
    bytes_sent = send(worker->socket_worker, &ack_pc, sizeof(uint32_t), MSG_NOSIGNAL);
    
    if (bytes_sent != sizeof(uint32_t)) {
        log_error(logger, "❌ Error enviando ACK_PC_RECIBIDO");
    } else {
        log_info(logger, "✅ ACK_PC_RECIBIDO enviado al Worker %d", worker->worker_id);
    }
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 5: ESPERAR CONFIRMACIÓN FINAL
    // ─────────────────────────────────────────────────────────────────────
    uint32_t confirmacion_net;
    bytes_recv = recv(worker->socket_worker, &confirmacion_net, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv == sizeof(uint32_t)) {
        uint32_t confirmacion = ntohl(confirmacion_net);
        if (confirmacion == OP_DESALOJO_COMPLETADO) {
            log_info(logger, "✅ DESALOJO_COMPLETADO confirmado por Worker %d", worker->worker_id);
        }
    }
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 6: ACTUALIZAR ESTADO DEL WORKER
    // ─────────────────────────────────────────────────────────────────────
    pthread_mutex_lock(&ctx->mutex);
    ctx->estado = (t_estado_desalojo)DESALOJO_COMPLETADO;
    pthread_mutex_unlock(&ctx->mutex);
    
    // Marcar worker como libre
    pthread_mutex_lock(&mutex_workers);
    worker->ocupado = false;
    worker->query_actual = -1;
    pthread_mutex_unlock(&mutex_workers);
    
    log_warning(logger, "════════════════════════════════════════════════════════");
    log_warning(logger, "✅ DESALOJO COMPLETADO EXITOSAMENTE");
    log_warning(logger, "   Worker:     %d", worker->worker_id);
    log_warning(logger, "   Query:      %d", query_id);
    log_warning(logger, "   PC Guardado: %u", pc_recibido);
    log_warning(logger, "════════════════════════════════════════════════════════");
    
    return pc_recibido;
}


uint32_t ejecutar_desalojo_sincronico_v2(t_worker* worker, int query_id, const char* motivo) {
    if (!worker || !worker->conectado || worker->socket_worker < 0) {
        log_error(logger, "❌ Worker inválido para desalojo");
        return 0;
    }
    
    int worker_index = worker->worker_id - 1;
    if (worker_index < 0 || worker_index >= MAX_WORKERS) {
        log_error(logger, "❌ Índice de worker inválido: %d", worker_index);
        return 0;
    }
    
    log_warning(logger, "════════════════════════════════════════════════════════");
    log_warning(logger, "🚨 INICIANDO DESALOJO SÍNCRONO");
    log_warning(logger, "   Worker:  %d", worker->worker_id);
    log_warning(logger, "   Query:   %d", query_id);
    log_warning(logger, "   Motivo:  %s", motivo);
    log_warning(logger, "════════════════════════════════════════════════════════");
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 1: MARCAR WORKER EN DESALOJO (CRÍTICO)
    // ─────────────────────────────────────────────────────────────────────
    pthread_mutex_lock(&mutex_workers);
    if (worker->en_desalojo) {
        pthread_mutex_unlock(&mutex_workers);
        log_warning(logger, "⚠️ Worker %d ya está en desalojo", worker->worker_id);
        return 0;
    }
    worker->en_desalojo = true;
    pthread_mutex_unlock(&mutex_workers);
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 2: PAUSAR EL THREAD DE PROCESAMIENTO DEL WORKER
    // ─────────────────────────────────────────────────────────────────────
    pthread_mutex_lock(&mutex_pausa_worker_thread);
    pausa_workers_activa[worker_index] = true;
    pthread_mutex_unlock(&mutex_pausa_worker_thread);
    
    log_info(logger, "⏸️  Thread del Worker %d PAUSADO", worker->worker_id);
    
    // Esperar un momento para que el thread se pause
    usleep(100000); // 100ms
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 3: CONFIGURAR TIMEOUT PARA SOCKET
    // ─────────────────────────────────────────────────────────────────────
    struct timeval timeout_recv;
    timeout_recv.tv_sec = 10;  // 10 segundos timeout total
    timeout_recv.tv_usec = 0;
    setsockopt(worker->socket_worker, SOL_SOCKET, SO_RCVTIMEO, 
              &timeout_recv, sizeof(timeout_recv));
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 4: ENVIAR SEÑAL DE DESALOJO
    // ─────────────────────────────────────────────────────────────────────
    uint32_t op_desalojo = htonl(OP_DESALOJAR_QUERY);
    ssize_t bytes_sent = send(worker->socket_worker, &op_desalojo, sizeof(uint32_t), MSG_NOSIGNAL);
    
    if (bytes_sent != sizeof(uint32_t)) {
        log_error(logger, "❌ Error enviando OP_DESALOJAR_QUERY: %zd bytes", bytes_sent);
        goto cleanup_error;
    }
    
    // Enviar query_id
    uint32_t query_id_net = htonl(query_id);
    bytes_sent = send(worker->socket_worker, &query_id_net, sizeof(uint32_t), MSG_NOSIGNAL);
    
    if (bytes_sent != sizeof(uint32_t)) {
        log_error(logger, "❌ Error enviando query_id: %zd bytes", bytes_sent);
        goto cleanup_error;
    }
    
    log_info(logger, "✅ Señal DESALOJAR_QUERY enviada");
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 5: ESPERAR ACK_DESALOJO
    // ─────────────────────────────────────────────────────────────────────
    uint32_t ack_desalojo_net;
    ssize_t bytes_recv = recv(worker->socket_worker, &ack_desalojo_net, 
                             sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv != sizeof(uint32_t)) {
        log_error(logger, "❌ Error recibiendo ACK_DESALOJO: %zd bytes (errno=%d, %s)", 
                 bytes_recv, errno, strerror(errno));
        goto cleanup_error;
    }
    
    uint32_t ack_desalojo = ntohl(ack_desalojo_net);
    if (ack_desalojo != OP_ACK_DESALOJO) {
        log_error(logger, "❌ ACK inválido: %u (esperado: %d)", 
                 ack_desalojo, OP_ACK_DESALOJO);
        goto cleanup_error;
    }
    
    log_info(logger, "✅ ACK_DESALOJO recibido");
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 6: RECIBIR OP_PC_DESALOJADO
    // ─────────────────────────────────────────────────────────────────────
    uint32_t op_pc_net;
    bytes_recv = recv(worker->socket_worker, &op_pc_net, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv != sizeof(uint32_t)) {
        log_error(logger, "❌ Error recibiendo OP_PC_DESALOJADO: %zd bytes", bytes_recv);
        goto cleanup_error;
    }
    
    uint32_t op_pc = ntohl(op_pc_net);
    if (op_pc != OP_PC_DESALOJADO) {
        log_error(logger, "❌ Código inválido: %u (esperado: OP_PC_DESALOJADO=%d)", 
                 op_pc, OP_PC_DESALOJADO);
        goto cleanup_error;
    }
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 7: RECIBIR VALOR DEL PC
    // ─────────────────────────────────────────────────────────────────────
    uint32_t pc_network;
    bytes_recv = recv(worker->socket_worker, &pc_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv != sizeof(uint32_t)) {
        log_error(logger, "❌ Error recibiendo PC: %zd bytes", bytes_recv);
        goto cleanup_error;
    }
    
    uint32_t pc_recibido = ntohl(pc_network);
    log_info(logger, "✅ PC recibido: %u", pc_recibido);
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 8: ENVIAR ACK_PC_RECIBIDO
    // ─────────────────────────────────────────────────────────────────────
    uint32_t ack_pc = htonl(OP_ACK_PC_RECIBIDO);
    bytes_sent = send(worker->socket_worker, &ack_pc, sizeof(uint32_t), MSG_NOSIGNAL);
    
    if (bytes_sent != sizeof(uint32_t)) {
        log_warning(logger, "⚠️ Error enviando ACK_PC_RECIBIDO (continuando)");
    } else {
        log_info(logger, "✅ ACK_PC_RECIBIDO enviado");
    }
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 9: ESPERAR DESALOJO_COMPLETADO
    // ─────────────────────────────────────────────────────────────────────
    uint32_t confirmacion_net;
    bytes_recv = recv(worker->socket_worker, &confirmacion_net, 
                     sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv == sizeof(uint32_t)) {
        uint32_t confirmacion = ntohl(confirmacion_net);
        if (confirmacion == OP_DESALOJO_COMPLETADO) {
            log_info(logger, "✅ DESALOJO_COMPLETADO confirmado");
        } else {
            log_warning(logger, "⚠️ Confirmación inesperada: %u", confirmacion);
        }
    } else {
        log_warning(logger, "⚠️ No se recibió DESALOJO_COMPLETADO (continuando)");
    }
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 10: ACTUALIZAR ESTADO DE LA QUERY
    // ─────────────────────────────────────────────────────────────────────
    pthread_mutex_lock(&mutex_queries);
    t_query* query = buscar_query_por_id_unsafe(query_id);
    if (query) {
        query->pc = pc_recibido;
        query->estado = QUERY_READY;
        query->worker_asignado = -1;
        query->tiempo_ingreso_ready = time(NULL);
        
        // Agregar a READY manteniendo orden
        bool agregada = false;
        for (int i = 0; i < list_size(lista_queries_ready); i++) {
            t_query* q = list_get(lista_queries_ready, i);
            if (query->prioridad < q->prioridad) {
                list_add_in_index(lista_queries_ready, i, query);
                agregada = true;
                break;
            }
        }
        if (!agregada) {
            list_add(lista_queries_ready, query);
        }
        
        log_info(logger, "✅ Query %d actualizada (PC=%u, estado=READY)", 
                 query_id, pc_recibido);
    }
    pthread_mutex_unlock(&mutex_queries);
    
    // ─────────────────────────────────────────────────────────────────────
    // PASO 11: LIBERAR WORKER Y REANUDAR THREAD
    // ─────────────────────────────────────────────────────────────────────
    pthread_mutex_lock(&mutex_workers);
    worker->ocupado = false;
    worker->query_actual = -1;
    worker->en_desalojo = false;
    pthread_mutex_unlock(&mutex_workers);
    
    // Reanudar thread
    pthread_mutex_lock(&mutex_pausa_worker_thread);
    pausa_workers_activa[worker_index] = false;
    pthread_cond_broadcast(&cond_reanudar_worker_thread);
    pthread_mutex_unlock(&mutex_pausa_worker_thread);
    
    log_info(logger, "▶️  Thread del Worker %d REANUDADO", worker->worker_id);
    
    log_warning(logger, "════════════════════════════════════════════════════════");
    log_warning(logger, "✅ DESALOJO COMPLETADO EXITOSAMENTE");
    log_warning(logger, "   Worker:      %d", worker->worker_id);
    log_warning(logger, "   Query:       %d", query_id);
    log_warning(logger, "   PC Guardado: %u", pc_recibido);
    log_warning(logger, "════════════════════════════════════════════════════════");
    
    return pc_recibido;
    
cleanup_error:
    // Limpiar estado en caso de error
    pthread_mutex_lock(&mutex_workers);
    worker->en_desalojo = false;
    worker->ocupado = false;
    worker->query_actual = -1;
    pthread_mutex_unlock(&mutex_workers);
    
    // Reanudar thread
    pthread_mutex_lock(&mutex_pausa_worker_thread);
    pausa_workers_activa[worker_index] = false;
    pthread_cond_broadcast(&cond_reanudar_worker_thread);
    pthread_mutex_unlock(&mutex_pausa_worker_thread);
    
    log_error(logger, "❌ Desalojo FALLÓ - Worker %d liberado", worker->worker_id);
    return 0;
}


bool desalojar_query_sincrono(t_worker* worker, const char* motivo) {
    if (!worker->ocupado || worker->query_actual == -1) {
        return false;
    }

    log_warning(logger, "════════════════════════════════════════════════════════");
    log_warning(logger, "🚨 INICIANDO DESALOJO SÍNCRONO");
    log_warning(logger, "   Worker:  %d", worker->worker_id);
    log_warning(logger, "   Query:   %d", worker->query_actual);
    log_warning(logger, "   Motivo:  %s", motivo);
    log_warning(logger, "════════════════════════════════════════════════════════");

    // ✅ PASO 1: MARCAR WORKER COMO EN DESALOJO (CON LOCK)
    pthread_mutex_lock(&mutex_workers);
    if (worker->en_desalojo) {
        pthread_mutex_unlock(&mutex_workers);
        log_warning(logger, "⚠️ Worker %d ya está en desalojo", worker->worker_id);
        return false;
    }
    worker->en_desalojo = true;
    pthread_mutex_unlock(&mutex_workers);

    // ✅ PASO 2: ENVIAR SEÑAL DE DESALOJO AL WORKER
    op_code codop = DESALOJAR_QUERY;
    ssize_t sent = send(worker->socket_worker, &codop, sizeof(op_code), MSG_NOSIGNAL);
    
    if (sent <= 0) {
        log_error(logger, "❌ Error enviando señal de desalojo");
        pthread_mutex_lock(&mutex_workers);
        worker->en_desalojo = false;
        pthread_mutex_unlock(&mutex_workers);
        return false;
    }

    log_info(logger, "✅ Señal DESALOJAR_QUERY enviada al Worker %d", worker->worker_id);

    // ✅ PASO 3: ESPERAR PC DEL WORKER (SÍNCRONO)
    uint32_t pc_network;
    ssize_t bytes_recv = recv(worker->socket_worker, &pc_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv != sizeof(uint32_t)) {
        log_error(logger, "❌ Error recibiendo PC del Worker");
        pthread_mutex_lock(&mutex_workers);
        worker->en_desalojo = false;
        pthread_mutex_unlock(&mutex_workers);
        return false;
    }

    uint32_t pc_recibido = ntohl(pc_network);
    log_info(logger, "✅ PC recibido del Worker %d: %u", worker->worker_id, pc_recibido);

    // ✅ PASO 4: ENVIAR ACK AL WORKER
    uint32_t ack = htonl(ACK_PC_RECEIVED);
    sent = send(worker->socket_worker, &ack, sizeof(uint32_t), MSG_NOSIGNAL);
    
    if (sent != sizeof(uint32_t)) {
        log_error(logger, "⚠️ Error enviando ACK, pero continuando...");
    }

    // ✅ PASO 5: ACTUALIZAR ESTADO DE LA QUERY
    pthread_mutex_lock(&mutex_queries);
    t_query* query = buscar_query_por_id_unsafe(worker->query_actual);
    if (query) {
        query->pc = pc_recibido;
        query->estado = QUERY_READY;
        query->worker_asignado = -1;
        
        // Agregar a READY manteniendo prioridad
        bool agregada = false;
        for (int i = 0; i < list_size(lista_queries_ready); i++) {
            t_query* q = list_get(lista_queries_ready, i);
            if (query->prioridad < q->prioridad) {
                list_add_in_index(lista_queries_ready, i, query);
                agregada = true;
                break;
            }
        }
        if (!agregada) {
            list_add(lista_queries_ready, query);
        }
        
        log_info(logger, "✅ Query %d movida a READY (PC=%u)", query->query_id, pc_recibido);
    }
    pthread_mutex_unlock(&mutex_queries);

    // ✅ PASO 6: LIBERAR WORKER
    pthread_mutex_lock(&mutex_workers);
    worker->ocupado = false;
    worker->query_actual = -1;
    worker->en_desalojo = false;
    pthread_mutex_unlock(&mutex_workers);

    log_warning(logger, "════════════════════════════════════════════════════════");
    log_warning(logger, "✅ DESALOJO SÍNCRONO COMPLETADO");
    log_warning(logger, "   Worker %d ahora está LIBRE", worker->worker_id);
    log_warning(logger, "════════════════════════════════════════════════════════");

    return true;
}


// ============================================================================
// FUNCIÓN PARA DESALOJAR QUERY POR PRIORIDAD (CORREGIDA)
// ============================================================================

bool desalojar_query_de_worker(t_worker* worker, const char* motivo) {
    if (!worker || !worker->ocupado || worker->query_actual == -1) {
        log_warning(logger, "⚠️ Worker no tiene query para desalojar");
        return false;
    }
    
    int query_id = worker->query_actual;
    
    // Buscar la query actual
    pthread_mutex_lock(&mutex_queries);
    t_query* query = buscar_query_por_id_unsafe(query_id);
    
    if (query == NULL) {
        pthread_mutex_unlock(&mutex_queries);
        log_error(logger, "❌ No se encontró Query %d para desalojar", query_id);
        return false;
    }
    
    // ⚠️ ELIMINAR ESTA LÍNEA (variable no usada)
    // int prioridad_original = query->prioridad;
    
    pthread_mutex_unlock(&mutex_queries);
    
    // Ejecutar protocolo de desalojo síncrono
    uint32_t pc_guardado = ejecutar_desalojo_sincronico(worker, query_id, motivo);
    
    if (pc_guardado == 0 && query->pc != 0) {
        // Si no se pudo obtener PC pero la query tenía progreso, usar PC conocido
        log_warning(logger, "⚠️ Usando último PC conocido: %u", query->pc);
        pc_guardado = query->pc;
    }
    
    // Guardar contexto de desalojo
    pthread_mutex_lock(&mutex_desalojadas);
    
    t_query_desalojada* contexto = malloc(sizeof(t_query_desalojada));
    if (contexto) {
        contexto->query = query;
        contexto->pc_guardado = pc_guardado;
        contexto->timestamp_desalojo = time(NULL);
        
        list_add(lista_queries_desalojadas, contexto);
        
        log_info(logger, "💾 Contexto guardado - Query %d, PC=%u", query_id, pc_guardado);
    }
    
    pthread_mutex_unlock(&mutex_desalojadas);
    
    // Actualizar estado de la query a READY para reprogramación
    pthread_mutex_lock(&mutex_queries);
    query->estado = QUERY_READY;
    query->pc = pc_guardado;
    query->tiempo_ingreso_ready = time(NULL);
    
    // Re-agregar a lista de READY
    list_add(lista_queries_ready, query);
    
    // Ordenar por prioridad
    list_sort(lista_queries_ready, (void*)comparar_prioridad_queries);
    
    pthread_mutex_unlock(&mutex_queries);
    
    log_info(logger, "✅ Query %d movida a READY con PC=%u", query_id, pc_guardado);
    
    return true;
}



void debug_mostrar_estado_queries(void) {
    //pthread_mutex_lock(&mutex_queries);
    
    log_info(logger, "=== DEBUG: ESTADO COMPLETO DE QUERIES ===");
    log_info(logger, "Queries en READY: %d", list_size(lista_queries_ready));
    log_info(logger, "Queries totales: %d", list_size(lista_todas_queries));
    
    // Mostrar queries en READY con más detalle
    if (list_size(lista_queries_ready) > 0) {
        log_info(logger, "--- QUERIES EN READY ---");
        for (int i = 0; i < list_size(lista_queries_ready); i++) {
            t_query* q = list_get(lista_queries_ready, i);
            log_info(logger, "  [%d] Query %d: path='%s', prioridad=%d, estado=%d, worker=%d", 
                     i, q->query_id, q->path_query, q->prioridad, q->estado, q->worker_asignado);
        }
    } else {
        log_info(logger, "--- NO HAY QUERIES EN READY ---");
    }
    
    // Mostrar todas las queries globales
    if (list_size(lista_todas_queries) > 0) {
        log_info(logger, "--- TODAS LAS QUERIES ---");
        for (int i = 0; i < list_size(lista_todas_queries); i++) {
            t_query* q = list_get(lista_todas_queries, i);
            log_info(logger, "  [%d] Query %d: path='%s', prioridad=%d, estado=%d, worker=%d", 
                     i, q->query_id, q->path_query, q->prioridad, q->estado, q->worker_asignado);
        }
    } else {
        log_info(logger, "--- NO HAY QUERIES GLOBALES ---");
    }
    
    log_info(logger, "=== FIN DEBUG ===");
    
    //pthread_mutex_unlock(&mutex_queries);
}

// INICIALIZACION Y CLEANUP
t_config_master* cargar_configuracion_master(char* path_config) {
    
    // Primero intentar con la ruta tal cual
    FILE* test_file = fopen(path_config, "r");
    if (test_file != NULL) {
        fclose(test_file);
        printf("Archivo encontrado en: %s\n", path_config);
    } else {
        // Si no se encuentra, intentar en el directorio padre
        char path_alternativo[1024];
        snprintf(path_alternativo, sizeof(path_alternativo), "../%s", path_config);
        
        test_file = fopen(path_alternativo, "r");
        if (test_file != NULL) {
            fclose(test_file);
            printf("Archivo encontrado en: %s\n", path_alternativo);
            // Usar la ruta alternativa
            path_config = path_alternativo;
        } else {
            fprintf(stderr, "Error: No se puede encontrar el archivo '%s'\n", path_config);
            fprintf(stderr, "También se buscó en: %s\n", path_alternativo);
            return NULL;
        }
    }
    
    t_config* config = config_create(path_config);
    
    if (config == NULL) {
        fprintf(stderr, "Error: No se pudo abrir el archivo de configuración: %s\n", path_config);
        return NULL;
    }

    printf("Archivo de configuración cargado exitosamente: %s\n", path_config);
    
    t_config_master* config_master = malloc(sizeof(t_config_master));
    
    // Validar y cargar PUERTO_ESCUCHA
    if (!config_has_property(config, "PUERTO_ESCUCHA")) {
        fprintf(stderr, "Error: Falta la propiedad PUERTO_ESCUCHA en el archivo de configuración\n");
        free(config_master);
        config_destroy(config);
        return NULL;
    }
    config_master->puerto_escucha = config_get_int_value(config, "PUERTO_ESCUCHA");

    printf("PUERTO_ESCUCHA: %d\n", config_master->puerto_escucha);
    
    // Validar y cargar ALGORITMO_PLANIFICACION
    if (!config_has_property(config, "ALGORITMO_PLANIFICACION")) {
        fprintf(stderr, "Error: Falta la propiedad ALGORITMO_PLANIFICACION en el archivo de configuración\n");
        free(config_master);
        config_destroy(config);
        return NULL;
    }
    config_master->algoritmo_planificacion = strdup(config_get_string_value(config, "ALGORITMO_PLANIFICACION"));
    
    // Validar y cargar TIEMPO_AGING
    if (!config_has_property(config, "TIEMPO_AGING")) {
        fprintf(stderr, "Error: Falta la propiedad TIEMPO_AGING en el archivo de configuración\n");
        free(config_master->algoritmo_planificacion);
        free(config_master);
        config_destroy(config);
        return NULL;
    }
    config_master->tiempo_aging = config_get_int_value(config, "TIEMPO_AGING");

    printf("TIEMPO_AGING: %d ms\n", config_master->tiempo_aging);
    
    // Validar y cargar LOG_LEVEL
    if (!config_has_property(config, "LOG_LEVEL")) {
        fprintf(stderr, "Error: Falta la propiedad LOG_LEVEL en el archivo de configuración\n");
        free(config_master->algoritmo_planificacion);
        free(config_master);
        config_destroy(config);
        return NULL;
    }
    config_master->log_level = strdup(config_get_string_value(config, "LOG_LEVEL"));

    printf("LOG_LEVEL: %s\n", config_master->log_level);
    
    config_destroy(config);
    return config_master;
}

void destruir_config_master(t_config_master* config) {
    if (config != NULL) {
        if (config->algoritmo_planificacion != NULL) {
            free(config->algoritmo_planificacion);
        }
        if (config->log_level != NULL) {
            free(config->log_level);
        }
        free(config);
    }
}


// En inicializar_estructuras_master, agregar:
void inicializar_estructuras_master(void) {
    lista_queries_ready = list_create();
    lista_workers = list_create();
    lista_todas_queries = list_create();
    lista_queries_desalojadas = list_create();
    
    if (lista_queries_ready == NULL || lista_workers == NULL || lista_todas_queries == NULL) {
        log_error(logger, "Error crítico: No se pudieron crear las listas");
        exit(EXIT_FAILURE);
    }
    
    log_info(logger, "Estructuras inicializadas:");
    log_info(logger, "   - lista_queries_ready: %p (size: %d)", lista_queries_ready, list_size(lista_queries_ready));
    log_info(logger, "   - lista_todas_queries: %p (size: %d)", lista_todas_queries, list_size(lista_todas_queries));
    log_info(logger, "   - lista_workers: %p (size: %d)", lista_workers, list_size(lista_workers));
    
    pthread_mutex_init(&mutex_queries, NULL);
    pthread_mutex_init(&mutex_workers, NULL);
    pthread_mutex_init(&mutex_planificacion, NULL);
    pthread_mutex_init(&mutex_desalojadas, NULL);
    
    // ✅ Inicializar array de contextos de desalojo
    inicializar_contextos_desalojo();
    
    // ✅ Inicializar array de pausas
    for (int i = 0; i < MAX_WORKERS; i++) {
        pausa_workers_activa[i] = false;
    }
    
    log_info(logger, "Mutex y variables de sincronización inicializados");
}

void destruir_estructuras_master(void) {
    pthread_mutex_lock(&mutex_queries);
    if (lista_queries_ready != NULL) {
        list_destroy_and_destroy_elements(lista_queries_ready, (void*)eliminar_query);
    }
    if (lista_todas_queries != NULL) { 
        list_destroy_and_destroy_elements(lista_todas_queries, (void*)eliminar_query);
    }
    if (cola_queries_ready != NULL) {
        queue_destroy(cola_queries_ready);
    }
    pthread_mutex_unlock(&mutex_queries);
    
    pthread_mutex_lock(&mutex_workers);
    if (lista_workers != NULL) {
        list_destroy_and_destroy_elements(lista_workers, (void*)eliminar_worker);
    }
    pthread_mutex_unlock(&mutex_workers);

    if (lista_queries_desalojadas != NULL) {
        list_destroy_and_destroy_elements(lista_queries_desalojadas, free);
    }
    pthread_mutex_destroy(&mutex_desalojadas); 
    
    pthread_mutex_destroy(&mutex_queries);
    pthread_mutex_destroy(&mutex_workers);
    pthread_mutex_destroy(&mutex_planificacion);
    
    // Destruir mutex y cond de pausa
    pthread_mutex_destroy(&mutex_pausa_worker_thread);
    pthread_cond_destroy(&cond_reanudar_worker_thread);
    
    // Destruir contextos de desalojo
    for (int i = 0; i < MAX_WORKERS; i++) {
        pthread_mutex_destroy(&contextos_desalojo[i].mutex);
        pthread_cond_destroy(&contextos_desalojo[i].cond_pc_recibido);
    }
    
    log_info(logger, "Estructuras del Master destruidas");
}

void iniciar_servidor_master(void) {
    int socket_servidor = iniciar_servidor(logger, config_global->puerto_escucha);
    
    if (socket_servidor == -1) {
        log_error(logger, "Error al iniciar el servidor Master");
        return;
    }
    
    log_info(logger, "Servidor Master iniciado en puerto %d", config_global->puerto_escucha);
    log_info(logger, "Esperando conexiones de Query Control y Workers...");
    
    while (sistema_activo) {
        int socket_cliente = esperar_cliente(logger, socket_servidor);
        
        if (socket_cliente == -1) {
            log_error(logger, "Error al aceptar cliente");
            continue;
        }

        log_info(logger, "Nuevo cliente conectado - Socket: %d", socket_cliente);
        
        // Recibir handshake para identificar tipo de módulo
        op_code cod_op;
        ssize_t bytes = recv(socket_cliente, &cod_op, sizeof(op_code), MSG_WAITALL);
        
        if (bytes <= 0) {
            log_warning(logger, "Cliente se desconectó antes del handshake");
            close(socket_cliente);
            continue;
        }

        log_info(logger, "Handshake recibido: código %d", cod_op);
        
        // Crear argumentos para el hilo
        t_args_hilo* args = malloc(sizeof(t_args_hilo));
        args->socket_cliente = socket_cliente;
        
        pthread_t hilo_cliente;
        const char* nombre_modulo = "Desconocido";
        
        switch (cod_op) {
            case QUERY_CONTROL:
                nombre_modulo = "Query Control";
                log_info(logger, "## Se conecta el Query Control - Socket: %d", socket_cliente);
                args->tipo_modulo = MASTER;
                pthread_create(&hilo_cliente, NULL, atender_query_control, args);
                pthread_detach(hilo_cliente);
                break;
                
            case WORKER:
                nombre_modulo = "Worker";
                log_info(logger, "## Se conecta un Worker - Socket: %d", socket_cliente);
                args->tipo_modulo = WORKER;
                pthread_create(&hilo_cliente, NULL, atender_worker, args);
                pthread_detach(hilo_cliente);
                break;

            case HANDSHAKE_WORKER:  // Código 102 - Handshake específico
                nombre_modulo = "Worker";
                log_info(logger, "## Se conecta un Worker (HANDSHAKE_WORKER=102) - Socket: %d", socket_cliente);
                args->tipo_modulo = WORKER;
                pthread_create(&hilo_cliente, NULL, atender_worker, args);
                pthread_detach(hilo_cliente);
                break;

            case HANDSHAKE_QUERY_CONTROL:
                nombre_modulo = "Query Control";
                log_info(logger, "## Se conecta el Query Control - Socket: %d", socket_cliente);

                // 1️. ENVIAR CONFIRMACION
                op_code conf = CONFIRMATION;
                send(socket_cliente, &conf, sizeof(op_code), 0);

                // 2️. Crear hilo
                args->tipo_modulo = QUERY_CONTROL;
                pthread_create(&hilo_cliente, NULL, atender_query_control, args);
                pthread_detach(hilo_cliente);
                break;
                
            default:
                log_warning(logger, "Tipo de módulo no reconocido: %d", cod_op);
                close(socket_cliente);
                free(args);
                break;
        }

        // Log adicional mostrando cantidad actual de módulos conectados
        if (cod_op == QUERY_CONTROL || cod_op == WORKER || cod_op == HANDSHAKE_WORKER) {
            pthread_mutex_lock(&mutex_workers);
            int cantidad_workers = list_size(lista_workers);
            pthread_mutex_unlock(&mutex_workers);
            
            log_info(logger, "## %s conectado - Cantidad de Workers: %d", 
                     nombre_modulo, cantidad_workers);
        }
    }
    
    close(socket_servidor);
}


// QUERY
void recibir_solicitud_query_control(int socket_qc, char** path_query, int* prioridad) {
    log_info(logger, "Recibiendo solicitud de Query Control...");
    
    // 1. Recibir tamaño del path
    uint32_t tam_path_network;
    ssize_t bytes_recv = recv(socket_qc, &tam_path_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        if (bytes_recv == 0) {
            log_info(logger, "Query Control cerró la conexión durante recepción de tamaño");
        } else {
            log_error(logger, "Error al recibir tamaño del path: %s", strerror(errno));
        }
        *path_query = NULL;
        return;
    }
    
    uint32_t tam_path = ntohl(tam_path_network);
    log_info(logger, "Tamaño del path recibido: %u bytes", tam_path);
    
    // Validar tamaño razonable
    if (tam_path == 0 || tam_path > 4096) {
        log_error(logger, "Tamaño de path inválido: %u bytes (máximo 4096)", tam_path);
        *path_query = NULL;
        return;
    }
    
    // 2. Recibir el path
    *path_query = malloc(tam_path);
    if (*path_query == NULL) {
        log_error(logger, "Error al allocar memoria para path");
        return;
    }
    
    bytes_recv = recv(socket_qc, *path_query, tam_path, MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        log_error(logger, "Error al recibir path del paquete: %s", strerror(errno));
        free(*path_query);
        *path_query = NULL;
        return;
    }
    
    // Asegurar terminación nula
    if ((*path_query)[tam_path - 1] != '\0') {
        char* temp = realloc(*path_query, tam_path + 1);
        if (temp) {
            *path_query = temp;
            (*path_query)[tam_path] = '\0';
        }
    }
    
    log_info(logger, "Path recibido: '%s'", *path_query);
    
    // 3. Recibir la prioridad
    int prioridad_network;
    bytes_recv = recv(socket_qc, &prioridad_network, sizeof(int), MSG_WAITALL);
    
    if (bytes_recv <= 0) {
        log_error(logger, "Error al recibir prioridad: %s", strerror(errno));
        free(*path_query);
        *path_query = NULL;
        return;
    }
    
    *prioridad = ntohl(prioridad_network);
    
    // Validar prioridad en rango razonable
    if (*prioridad < 0 || *prioridad > 100) {
        log_warning(logger, "Prioridad fuera de rango razonable: %d", *prioridad);
        // No fallar, solo loguear advertencia
    }
    
    log_info(logger, "Prioridad recibida: %d", *prioridad);
    log_info(logger, "Solicitud de Query Control procesada exitosamente");
}

void* atender_query_control(void* args) {
    t_args_hilo* argumentos = (t_args_hilo*)args;
    int socket_qc = argumentos->socket_cliente;
    free(argumentos);
    
    log_info(logger, "=== INICIANDO ATENCIÓN QUERY CONTROL (Socket %d) ===", socket_qc);
    
    int intentos_fallidos = 0;
    const int MAX_INTENTOS_FALLIDOS = 10;
    
    while (sistema_activo && intentos_fallidos < MAX_INTENTOS_FALLIDOS) {
        char* path_query = NULL;
        int prioridad = 0;

        log_info(logger, "Esperando solicitud de Query Control (Socket %d)...", socket_qc);
        
        recibir_solicitud_query_control(socket_qc, &path_query, &prioridad);
        
        if (path_query == NULL) {
            log_warning(logger, "Query Control (Socket %d) envió datos inválidos. Intentos fallidos: %d", 
                       socket_qc, intentos_fallidos + 1);
            intentos_fallidos++;
            
            // Verificar si el socket sigue conectado
            char buffer;
            ssize_t bytes = recv(socket_qc, &buffer, 1, MSG_PEEK | MSG_DONTWAIT);
            if (bytes == 0) {
                log_info(logger, "Query Control cerró la conexión");
                break;
            } else if (bytes < 0 && errno == EAGAIN) {
                // Conexión aún activa, continuar
                usleep(100000); // Esperar 100ms antes de reintentar
                continue;
            }
            continue;
        }
        
        intentos_fallidos = 0;  // Resetear contador al recibir query válida

        log_info(logger, "📨 QUERY RECIBIDA - Path: %s, Prioridad: %d", path_query, prioridad);
        
        // Crear nueva query
        t_query* nueva_query = crear_query(path_query, prioridad, socket_qc);
        free(path_query);
        
        if (nueva_query == NULL) {
            log_error(logger, "❌ Error al crear query");
            continue;
        }
        
        log_info(logger, "Query %d creada exitosamente", nueva_query->query_id);
        
        agregar_query_a_ready(nueva_query);
        
        debug_mostrar_estado_queries();
        
        planificar_siguiente_query();
    }
    
    if (intentos_fallidos >= MAX_INTENTOS_FALLIDOS) {
        log_error(logger, "Se superó el máximo de intentos fallidos para el socket %d. Cerrando conexión.", socket_qc);
    }
    
    log_info(logger, "=== FIN ATENCIÓN QUERY CONTROL (Socket %d) ===", socket_qc);
    close(socket_qc);
    return NULL;
}

t_query* crear_query(char* path_query, int prioridad, int socket_qc) {
    log_info(logger, "CREAR_QUERY - Iniciando creación...");
    log_info(logger, "   - Path: '%s'", path_query);
    log_info(logger, "   - Prioridad: %d", prioridad);
    log_info(logger, "   - Socket QC: %d", socket_qc);
    
    t_query* query = malloc(sizeof(t_query));
    if (query == NULL) {
        log_error(logger, "Error al allocar memoria para query");
        return NULL;
    }
    log_info(logger, "   - Memoria allocada para query struct");
    
    query->query_id = contador_query_id++;
    query->prioridad = prioridad;
    query->prioridad_original = prioridad;
    
    log_info(logger, "   - Query ID asignado: %d", query->query_id);
    
    // Copiar path
    query->path_query = strdup(path_query);
    if (query->path_query == NULL) {
        log_error(logger, "Error al copiar path_query");
        free(query);
        return NULL;
    }
    log_info(logger, "   - Path copiado: '%s'", query->path_query);
    
    query->socket_query_control = socket_qc;
    query->worker_asignado = -1;
    query->estado = QUERY_READY;
    query->pc = 0;
    query->ciclos_en_ready = 0;
    query->cancelada = false;

    log_info(logger, "   - Campos inicializados");

    // AGREGAR A LISTA GLOBAL
    pthread_mutex_lock(&mutex_queries);
    log_info(logger, "   - Mutex queries adquirido");
    
    list_add(lista_todas_queries, query);
    int total_queries_global = list_size(lista_todas_queries);
    
    pthread_mutex_unlock(&mutex_queries);
    log_info(logger, "   - Mutex queries liberado");
    
    log_info(logger, "Query %d creada exitosamente - Path: '%s', Prioridad: %d, Total queries global: %d", 
             query->query_id, query->path_query, query->prioridad, total_queries_global);
    
    logging_conexion_query_control(query);
    return query;
}

// Función para detectar si una nueva query tiene mayor prioridad que las en ejecución
bool hay_query_ejecutando_con_menor_prioridad(int prioridad_nueva) {
    bool encontrada = false;
    
    LOCK_WORKERS();
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* worker = list_get(lista_workers, i);
        if (worker->ocupado && worker->conectado) {
            t_query* query_exec = buscar_query_por_id(worker->query_actual);
            if (query_exec != NULL && query_exec->prioridad > prioridad_nueva) {
                encontrada = true;
                break;
            }
        }
    }
    UNLOCK_WORKERS();
    
    return encontrada;
}

// Obtener worker con la query de menor prioridad en ejecución
t_worker* obtener_worker_con_menor_prioridad_ejecucion(void) {
    t_worker* worker_menor = NULL;
    int menor_prioridad = -1;
    
    LOCK_WORKERS();
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* worker = list_get(lista_workers, i);
        if (worker->ocupado && worker->conectado) {
            t_query* query = buscar_query_por_id(worker->query_actual);
            if (query != NULL && query->estado == QUERY_EXEC) {
                if (menor_prioridad == -1 || query->prioridad > menor_prioridad) {
                    menor_prioridad = query->prioridad;
                    worker_menor = worker;
                }
            }
        }
    }
    UNLOCK_WORKERS();
    
    return worker_menor;
}


void agregar_query_a_ready(t_query* query) {
    log_info(logger, "📥 AGREGAR_QUERY_A_READY - Iniciando para Query %d", query->query_id);
    
    pthread_mutex_lock(&mutex_queries);
    
    // Verificar duplicados
    bool ya_existe = false;
    for (int i = 0; i < list_size(lista_queries_ready); i++) {
        t_query* q = list_get(lista_queries_ready, i);
        if (q->query_id == query->query_id) {
            ya_existe = true;
            log_warning(logger, "⚠️  Query %d ya existe en READY (índice %d)", 
                       query->query_id, i);
            break;
        }
    }
    
    if (!ya_existe) {
        query->ciclos_en_ready = 0;
        query->estado = QUERY_READY;
        query->worker_asignado = -1;
        
        list_add(lista_queries_ready, query);
        log_info(logger, "✅ Query %d agregada a lista_queries_ready", query->query_id);
        
        // ✅ ORDENAR INMEDIATAMENTE SI ESTAMOS EN MODO PRIORIDADES
        if (strcmp(config_global->algoritmo_planificacion, "PRIORIDADES") == 0) {
            list_sort(lista_queries_ready, (void*)comparar_prioridad_queries);
            log_info(logger, "🔢 Lista READY reordenada por prioridad");
            
            // Mostrar orden actual
            log_info(logger, "📋 Queries en READY después de agregar Query %d:", query->query_id);
            for (int i = 0; i < list_size(lista_queries_ready); i++) {
                t_query* q = list_get(lista_queries_ready, i);
                log_info(logger, "   [%d] Query %d - Prioridad: %d, PC: %u", 
                        i, q->query_id, q->prioridad, q->pc);
            }
        }
    }
    
    pthread_mutex_unlock(&mutex_queries);
    
    // ✅ BUSCAR WORKER LIBRE
    log_info(logger, "🔍 Buscando worker libre para Query %d (prioridad=%d)", 
             query->query_id, query->prioridad);
    
    bool worker_libre_encontrado = false;
    
    LOCK_WORKERS();
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* w = list_get(lista_workers, i);
        if (w->conectado && !w->ocupado) {
            worker_libre_encontrado = true;
            log_info(logger, "✅ Worker %d encontrado (libre)", w->worker_id);
            break;
        }
    }
    UNLOCK_WORKERS();
    
    if (worker_libre_encontrado) {
        log_info(logger, "✅ Hay worker libre, planificando...");
        
        // ✅ PEQUEÑO DELAY PARA EVITAR RACE CONDITIONS
        usleep(50000);  // 50ms
        
        planificar_siguiente_query();
        return;
    }
    
    // No hay workers libres - verificar desalojo por prioridad
    log_info(logger, "════════════════════════════════════════════════════════");
    log_info(logger, "🔍 No hay workers libres");
    log_info(logger, "   Verificando prioridad de Query %d vs queries en ejecución", 
             query->query_id);
    log_info(logger, "════════════════════════════════════════════════════════");
    
    bool hay_menor_prioridad = hay_query_ejecutando_con_menor_prioridad(query->prioridad);
    
    if (hay_menor_prioridad) {
        log_warning(logger, "════════════════════════════════════════════════════════");
        log_warning(logger, "🚨 DESALOJO POR PRIORIDAD");
        log_warning(logger, "   Nueva Query %d (prioridad=%d) tiene MAYOR prioridad", 
                   query->query_id, query->prioridad);
        log_warning(logger, "   que alguna query en ejecución");
        log_warning(logger, "════════════════════════════════════════════════════════");
        
        t_worker* worker_a_desalojar = obtener_worker_con_menor_prioridad_ejecucion();
        
        if (worker_a_desalojar != NULL) {
            LOCK_QUERIES();
            t_query* query_victima = buscar_query_por_id_unsafe(worker_a_desalojar->query_actual);
            int prioridad_victima = query_victima ? query_victima->prioridad : -1;
            int id_victima = query_victima ? query_victima->query_id : -1;
            UNLOCK_QUERIES();
            
            log_warning(logger, "════════════════════════════════════════════════════════");
            log_warning(logger, "🔄 INICIANDO DESALOJO");
            log_warning(logger, "   Query DESALOJADA: %d (prioridad=%d) en Worker %d",
                       id_victima, prioridad_victima, worker_a_desalojar->worker_id);
            log_warning(logger, "   Query NUEVA:      %d (prioridad=%d)",
                       query->query_id, query->prioridad);
            log_warning(logger, "   Motivo:          PRIORIDAD_MAYOR");
            log_warning(logger, "════════════════════════════════════════════════════════");
            
            guardar_query_desalojada(worker_a_desalojar);
            desalojar_query_de_worker(worker_a_desalojar, "PRIORIDAD_MAYOR");
            
            // ✅ ESPERAR A QUE EL DESALOJO COMPLETE
            usleep(200000);  // 200ms
            
            // ✅ AHORA SÍ PLANIFICAR
            log_info(logger, "🔄 Planificando después de desalojo completado");
            planificar_siguiente_query();
        }
    } else {
        log_info(logger, "════════════════════════════════════════════════════════");
        log_info(logger, "ℹ️ Query %d (prioridad=%d) NO tiene mayor prioridad", 
                query->query_id, query->prioridad);
        log_info(logger, "   Esperando en READY...");
        log_info(logger, "════════════════════════════════════════════════════════");
    }
}

void mover_query_a_exec(t_query* query, int worker_id) {
    query->estado = QUERY_EXEC;
    query->worker_asignado = worker_id;
    query->ciclos_en_ready = 0;  // Reiniciar al pasar a EXEC
    
    log_info(logger, "Query %d: READY → EXEC (Worker %d asignado)", query->query_id, worker_id);
}

void enviar_query_a_worker_sin_lock(t_query* query, t_worker* worker) {
    log_info(logger, "📤 ENVIANDO QUERY %d AL WORKER %d", query->query_id, worker->worker_id);
    
    // 1. Enviar código EJECUTAR_QUERY
    op_code cod_op = EJECUTAR_QUERY; // 200
    if (send(worker->socket_worker, &cod_op, sizeof(op_code), MSG_NOSIGNAL) != sizeof(op_code)) {
        log_error(logger, "❌ Error enviando EJECUTAR_QUERY");
        return;
    }
    
    // 2. Enviar datos en orden NETWORK
    uint32_t query_id_net = htonl(query->query_id);
    uint32_t pc_net = htonl(query->pc);
    
    // Path con tamaño
    uint32_t path_len = strlen(query->path_query) + 1;
    uint32_t path_len_net = htonl(path_len);
    
    // Enviar todo
    send(worker->socket_worker, &query_id_net, sizeof(uint32_t), MSG_NOSIGNAL);
    send(worker->socket_worker, &pc_net, sizeof(uint32_t), MSG_NOSIGNAL);
    send(worker->socket_worker, &path_len_net, sizeof(uint32_t), MSG_NOSIGNAL);
    send(worker->socket_worker, query->path_query, path_len, MSG_NOSIGNAL);
    
    // 3. Actualizar estados
    worker->ocupado = true;
    worker->query_actual = query->query_id;
    query->estado = QUERY_EXEC;
    query->worker_asignado = worker->worker_id;
    
    log_info(logger, "✅ Query %d enviada al Worker %d", query->query_id, worker->worker_id);
}

void planificar_siguiente_query(void) {
    LOCK_PLANIFICACION();
    
    log_info(logger, "══════════════════════════");
    log_info(logger, " INICIANDO PLANIFICACIÓN   ");
    log_info(logger, "══════════════════════════");
    
    LOCK_QUERIES();
    LOCK_WORKERS();
    
    // ✅ VERIFICAR QUE NO HAYA WORKERS EN DESALOJO
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* w = list_get(lista_workers, i);
        if (w->en_desalojo) {
            log_error(logger, "❌ Worker %d está en desalojo - NO asignar nuevas queries", 
                     w->worker_id);
            UNLOCK_WORKERS();
            UNLOCK_QUERIES();
            UNLOCK_PLANIFICACION();
            return;
        }
    }
    
    int queries_ready = list_size(lista_queries_ready);
    int workers_total = list_size(lista_workers);
    int workers_libres = 0;
    
    log_info(logger, " ESTADO INICIAL DEL SISTEMA ");
    log_info(logger, " ════════════════════════════");
    log_info(logger, "Queries en READY: %-28d", queries_ready);
    log_info(logger, "Workers totales: %-29d║", workers_total);
    
    // ✅ CONTAR WORKERS LIBRES (sin en_desalojo)
    for (int i = 0; i < workers_total; i++) {
        t_worker* w = list_get(lista_workers, i);
        log_info(logger, "  Worker %d: %s, %s, query=%d, en_desalojo=%d",
                 w->worker_id,
                 w->conectado ? "conectado" : "desconectado",
                 w->ocupado ? "ocupado" : "libre",
                 w->query_actual,
                 w->en_desalojo);
        
        // ✅ SOLO CONTAR COMO LIBRE SI NO ESTÁ EN DESALOJO
        if (w->conectado && !w->ocupado && !w->en_desalojo) {
            workers_libres++;
        }
    }
    
    log_info(logger, " Workers libres (reales): %-29d", workers_libres);
    log_info(logger, "════════════════════════════");
    
    if (queries_ready == 0) {
        log_info(logger, "❌ No hay queries en READY");
        goto cleanup;
    }
    
    if (workers_libres == 0) {
        log_warning(logger, "⚠️ No hay workers libres disponibles");
        
        // Verificar desalojo por prioridad solo si estamos en modo PRIORIDADES
        if (strcmp(config_global->algoritmo_planificacion, "PRIORIDADES") == 0) {
            log_info(logger, "🔍 Modo PRIORIDADES: Verificando desalojo...");
            
            UNLOCK_PLANIFICACION();
            UNLOCK_WORKERS();
            UNLOCK_QUERIES();
            
            //verificar_desalojo_post_operacion();
            return;
        }
        
        goto cleanup;
    }
    
    // ✅ ORDENAR POR PRIORIDAD (menor número = mayor prioridad)
    if (strcmp(config_global->algoritmo_planificacion, "PRIORIDADES") == 0) {
        list_sort(lista_queries_ready, (void*)comparar_prioridad_queries);
        log_info(logger, "🔢 Lista ordenada por PRIORIDAD");
        
        // ✅ MOSTRAR ORDEN
        log_info(logger, "📋 Orden actual (menor número = mayor prioridad):");
        for (int i = 0; i < queries_ready; i++) {
            t_query* q = list_get(lista_queries_ready, i);
            log_info(logger, "  [%d] Query %d - Prioridad: %d (Estado: %d)",
                     i, q->query_id, q->prioridad, q->estado);
        }
    }
    
    int queries_enviadas = 0;
    
    // ✅ ASIGNAR QUERIES A WORKERS
    while (workers_libres > 0 && queries_ready > 0) {
        
        // ✅ SELECCIONAR PRIMERA QUERY EN READY (ya está ordenada)
        t_query* query_a_ejecutar = NULL;
        int query_index = -1;
        
        for (int i = 0; i < list_size(lista_queries_ready); i++) {
            t_query* q = list_get(lista_queries_ready, i);
            if (q->estado == QUERY_READY) {
                query_a_ejecutar = q;
                query_index = i;
                break;
            }
        }
        
        if (!query_a_ejecutar || query_index == -1) {
            log_error(logger, "❌ No se encontró query válida");
            break;
        }
        
        // ✅ BUSCAR WORKER LIBRE (sin en_desalojo)
        t_worker* worker_asignado = NULL;
        for (int i = 0; i < workers_total; i++) {
            t_worker* w = list_get(lista_workers, i);
            
            // ✅ VERIFICACIÓN ESTRICTA
            if (w->conectado && !w->ocupado && !w->en_desalojo) {
                worker_asignado = w;
                break;
            }
        }
        
        if (!worker_asignado) {
            log_error(logger, "❌ No se encontró worker libre");
            break;
        }
        
        log_info(logger, "🎯 ASIGNANDO: Query %d (prioridad=%d) → Worker %d",
                 query_a_ejecutar->query_id, query_a_ejecutar->prioridad, 
                 worker_asignado->worker_id);
        
        // ✅ REMOVER DE READY
        list_remove(lista_queries_ready, query_index);
        
        // ✅ ENVIAR AL WORKER
        enviar_query_a_worker_sin_lock(query_a_ejecutar, worker_asignado);
        
        queries_enviadas++;
        workers_libres--;
        queries_ready--;
        
        log_info(logger, "✅ Query %d asignada al Worker %d", 
                 query_a_ejecutar->query_id, worker_asignado->worker_id);
    }
    
    log_info(logger, "══════════════════════════════");
    log_info(logger, "  RESULTADO DE PLANIFICACIÓN  ");
    log_info(logger, "══════════════════════════════");
    log_info(logger, " Queries enviadas: %-28d", queries_enviadas);
    log_info(logger, " Queries pendientes: %-27d", queries_ready);
    log_info(logger, " Workers libres restantes: %-24d", workers_libres);
    
    if (queries_enviadas > 0) {
        log_info(logger, " ✅ PLANIFICACIÓN EXITOSA  ");
    } else {
        log_info(logger, " ℹ️  SIN ASIGNACIONES   ");
    }
    
    log_info(logger, "══════════════════════════════");
    
cleanup:
    UNLOCK_WORKERS();
    UNLOCK_QUERIES();
    UNLOCK_PLANIFICACION();
    
    log_info(logger, "═══════════════════════════");
    log_info(logger, " PLANIFICACIÓN COMPLETADA ");
    log_info(logger, "═══════════════════════════");
}

void finalizar_query(t_query* query, const char* motivo) {
    query->estado = QUERY_EXIT;
    
    // Verificar que el socket del Query Control sigue conectado
    if (query->socket_query_control != -1) {
        // Verificar si el socket sigue válido
        struct stat socket_stat;
        if (fstat(query->socket_query_control, &socket_stat) == 0) {
            // Socket válido, enviar finalización
            enviar_finalizacion_a_query_control(query->socket_query_control, motivo);
            log_info(logger, "Finalización enviada a Query Control para query %d: %s", 
                     query->query_id, motivo);
        } else {
            log_info(logger, "Query Control desconectado, no se envía finalización para query %d", 
                     query->query_id);
        }
    } else {
        log_warning(logger, "Query %d no tiene socket de Query Control asociado", query->query_id);
    }
    
    if (query->worker_asignado != -1) {
        logging_finalizacion_query(query->query_id, query->worker_asignado);
    }
    
    // NO se elimina la query de lista_todas_queries inmediatamente (podría necesitarse para logs o estadísticas)
}

void cancelar_query(t_query* query) {
    query->cancelada = true;
    
    if (query->estado == QUERY_READY) {
        finalizar_query(query, "Query Control desconectado");
    } else if (query->estado == QUERY_EXEC) {
        t_worker* worker = buscar_worker_por_id(query->worker_asignado);
        if (worker != NULL) {
            desalojar_query_de_worker(worker, "DESCONEXION");
        }
        finalizar_query(query, "Query Control desconectado");
    }
}


// Versión CON LOCK - usar cuando NO se tiene el mutex
t_query* buscar_query_por_id(int query_id) {
    pthread_mutex_lock(&mutex_queries);
    
    t_query* query = buscar_query_por_id_unsafe(query_id);
    
    pthread_mutex_unlock(&mutex_queries);
    return query;
}

t_query* buscar_query_por_socket(int socket_qc) {
    for (int i = 0; i < list_size(lista_queries_ready); i++) {
        t_query* query = list_get(lista_queries_ready, i);
        if (query->socket_query_control == socket_qc) {
            return query;
        }
    }
    return NULL;
}

void eliminar_query(t_query* query) {
    if (query != NULL) {
        // Remover de todas las listas
        pthread_mutex_lock(&mutex_queries);
        list_remove_element(lista_queries_ready, query);
        list_remove_element(lista_todas_queries, query);
        pthread_mutex_unlock(&mutex_queries);
        
        if (query->path_query != NULL) {
            free(query->path_query);
        }
        free(query);
    }
}


// WORKER
t_worker* crear_worker(int socket_worker) {
    t_worker* worker = malloc(sizeof(t_worker));
    
    if (!worker) {
        log_error(logger, "Error al allocar memoria para worker");
        return NULL;
    }
    
    // ✅ INICIALIZAR TODOS LOS CAMPOS EXPLÍCITAMENTE
    memset(worker, 0, sizeof(t_worker));  // Primero todo a 0
    
    worker->worker_id = contador_worker_id++;
    worker->worker_id_str = NULL;
    worker->socket_worker = socket_worker;
    worker->ocupado = false;
    worker->conectado = true;
    worker->query_actual = -1;
    worker->en_desalojo = false;  // ✅ Explícitamente false
    
    log_debug(logger, "Worker %d creado: socket=%d, ocupado=%d, en_desalojo=%d",
              worker->worker_id, socket_worker, worker->ocupado, worker->en_desalojo);
    
    return worker;
}

void agregar_worker(t_worker* worker) {
    LOCK_WORKERS();
    list_add(lista_workers, worker);
    
    // ✅ DEBUG MEJORADO:
    log_info(logger, "## Worker agregado - ID: %d | Total Workers: %d", 
             worker->worker_id, list_size(lista_workers));
    
    // Mostrar todos los workers CON ESTADO DE DESALOJO
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* w = list_get(lista_workers, i);
        log_info(logger, "   - Worker %d: socket=%d, conectado=%d, ocupado=%d, en_desalojo=%d", 
                 w->worker_id, w->socket_worker, w->conectado, w->ocupado, w->en_desalojo);
    }
    
    UNLOCK_WORKERS();
}

void* atender_worker(void* args) {
    t_args_hilo* argumentos = (t_args_hilo*)args;
    int socket_worker = argumentos->socket_cliente;
    free(argumentos);
    
    // Recibir el ID del worker después del handshake
    char* worker_id = NULL;
    
    // Recibir tamaño del ID
    uint32_t tam_id_network;
    ssize_t bytes_recv = recv(socket_worker, &tam_id_network, sizeof(uint32_t), MSG_WAITALL);
    
    if (bytes_recv > 0) {
        uint32_t tam_id = ntohl(tam_id_network);
        
        if (tam_id > 0 && tam_id < 1024) { // Límite razonable
            worker_id = malloc(tam_id);
            bytes_recv = recv(socket_worker, worker_id, tam_id, MSG_WAITALL);
            
            if (bytes_recv > 0) {
                // Asegurar terminación NULL
                if (worker_id[tam_id - 1] != '\0') {
                    char* temp = realloc(worker_id, tam_id + 1);
                    if (temp) {
                        worker_id = temp;
                        worker_id[tam_id] = '\0';
                    }
                }
                log_info(logger, "Worker identificado con ID: %s", worker_id);
            } else {
                free(worker_id);
                worker_id = NULL;
            }
        }
    }
    
    // Si no se recibió ID, usar uno por defecto basado en contador
    if (worker_id == NULL) {
        worker_id = malloc(16);
        snprintf(worker_id, 16, "%d", contador_worker_id);
        log_info(logger, "No se recibió ID, usando ID por defecto: %s", worker_id);
    }

    // Enviar confirmación al worker
    op_code cod_op_confirmacion = CONFIRMATION;
    if (send(socket_worker, &cod_op_confirmacion, sizeof(op_code), MSG_NOSIGNAL) <= 0) {
        log_warning(logger, "Error al enviar confirmación al Worker");
        close(socket_worker);
        free(worker_id);
        return NULL;
    }
    
    log_info(logger, "Confirmación enviada al Worker (CONFIRMATION=103)");

    // Crear worker CON EL ID RECIBIDO
    //pthread_mutex_lock(&mutex_workers);
    t_worker* worker = crear_worker(socket_worker);
    
    // Asignar el ID recibido
    if (worker_id != NULL) {
        int id_numerico = atoi(worker_id);
        if (id_numerico > 0) {
            worker->worker_id = id_numerico;
            if (id_numerico >= contador_worker_id) {
                contador_worker_id = id_numerico + 1;
            }
        }
        log_info(logger, "Worker %d asociado con ID recibido: %s", worker->worker_id, worker_id);
        free(worker_id);
    }

    agregar_worker(worker);
    //pthread_mutex_unlock(&mutex_workers);
    
    // Log de conexión
    logging_conexion_worker(worker);
    
    // FORZAR PLANIFICACIÓN INMEDIATA AL CONECTAR WORKER
    log_info(logger, "🔄 Worker conectado - Ejecutando planificación inmediata");
    planificar_siguiente_query();
    
    // PROCESAR MENSAJES (PUEDE DURAR MUCHO TIEMPO)
    procesar_mensajes_worker(worker);

    // AL SALIR DEL LOOP, YA SE MANEJÓ LA DESCONEXIÓN
    log_info(logger, "Hilo de Worker %d terminando", worker->worker_id);

    return NULL;
}

t_worker* obtener_worker_libre(void) {
    log_info(logger, "🔍 Buscando worker libre...");
    
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* worker = list_get(lista_workers, i);
        
        if (!worker->ocupado && worker->conectado) {
            log_info(logger, "Worker %d encontrado (libre y conectado)", worker->worker_id);
            
            // MARCAR COMO OCUPADO INMEDIATAMENTE para evitar que otro hilo lo tome
            worker->ocupado = true;
            worker->query_actual = -2; // Estado temporal
            
            return worker;
        } else {
            log_debug(logger, "Worker %d no disponible (ocupado=%d, conectado=%d)", 
                     worker->worker_id, worker->ocupado, worker->conectado);
        }
    }
    
    log_info(logger, "❌ No se encontraron workers libres");
    return NULL;
}

t_worker* seleccionar_worker_prioridades(t_query* query_nueva) {
    t_worker* worker_libre = obtener_worker_libre();
    
    if (worker_libre != NULL) {
        return worker_libre;
    }
    
    // No hay workers libres, buscar uno con menor prioridad
    t_worker* worker_menor_prioridad = obtener_worker_con_menor_prioridad();
    
    if (worker_menor_prioridad != NULL) {
        t_query* query_actual = buscar_query_por_id(worker_menor_prioridad->query_actual);
        
        if (query_actual != NULL && query_nueva->prioridad < query_actual->prioridad) {
            // Desalojar query actual
            desalojar_query_de_worker(worker_menor_prioridad, "PRIORIDAD");
            return worker_menor_prioridad;
        }
    }
    
    return NULL;
}

t_worker* obtener_worker_con_menor_prioridad(void) {
    t_worker* worker_menor = NULL;
    int menor_prioridad = -1;  // Buscar el MAYOR número (menor prioridad)
    
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* worker = list_get(lista_workers, i);
        
        if (worker->ocupado && worker->conectado) {
            t_query* query = buscar_query_por_id(worker->query_actual);
            
            if (query != NULL) {
                // Buscar la query con MAYOR número (menor prioridad)
                if (menor_prioridad == -1 || query->prioridad > menor_prioridad) {
                    menor_prioridad = query->prioridad;
                    worker_menor = worker;
                }
            }
        }
    }
    
    if (worker_menor != NULL) {
        log_debug(logger, "Worker con menor prioridad: Worker %d (prioridad: %d)", 
                 worker_menor->worker_id, menor_prioridad);
    }
    
    return worker_menor;
}

t_worker* buscar_worker_por_id(int worker_id) {
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* worker = list_get(lista_workers, i);
        if (worker->worker_id == worker_id) {
            return worker;
        }
    }
    return NULL;
}

// Función para manejar desconexión de Query Control
void manejar_desconexion_query_control(int socket_qc) {
    pthread_mutex_lock(&mutex_queries);
    
    // Buscar todas las queries de este Query Control
    for (int i = list_size(lista_queries_ready) - 1; i >= 0; i--) {
        t_query* query = list_get(lista_queries_ready, i);
        if (query->socket_query_control == socket_qc) {
            log_info(logger, "Cancelando query %d por desconexión de Query Control", 
                     query->query_id);
            logging_desconexion_query_control(query);
            cancelar_query(query);
        }
    }
    
    pthread_mutex_unlock(&mutex_queries);
}

void mostrar_resultado_read_consola(uint32_t query_id, int worker_id, const char* file_tag, uint32_t size_datos, char* datos) {
    printf("\n");
    printf("────────────────────────────────────────────────────────────────────────────────\n");
    printf("                     RESULTADO READ - MASTER\n");
    printf("────────────────────────────────────────────────────────────────────────────────\n");
    printf("Query ID:  %u\n", query_id);
    printf("Worker ID: %d\n", worker_id);
    printf("File:      %s\n", file_tag);
    printf("Tamaño:    %u bytes\n", size_datos);
    printf("────────────────────────────────────────────────────────────────────────────────\n");
    printf("Datos leídos:\n");
    printf("\n");
    
    // Procesar el buffer para concatenar bloques y manejar \0 como separadores
    char* buffer_procesado = malloc(size_datos + 1);
    uint32_t pos_procesado = 0;
    uint32_t pos_original = 0;
    
    while (pos_original < size_datos) {
        // Buscar el próximo carácter no nulo
        uint32_t inicio_linea = pos_original;
        while (inicio_linea < size_datos && datos[inicio_linea] == '\0') {
            inicio_linea++;
        }
        
        if (inicio_linea >= size_datos) break;
        
        // Encontrar el final de esta "línea" (próximo \0 o fin del buffer)
        uint32_t fin_linea = inicio_linea;
        while (fin_linea < size_datos && datos[fin_linea] != '\0') {
            fin_linea++;
        }
        
        // Copiar esta línea al buffer procesado
        uint32_t longitud_linea = fin_linea - inicio_linea;
        if (longitud_linea > 0) {
            // Si no es la primera línea, agregar salto de línea
            if (pos_procesado > 0) {
                buffer_procesado[pos_procesado++] = '\n';
            }
            
            memcpy(buffer_procesado + pos_procesado, datos + inicio_linea, longitud_linea);
            pos_procesado += longitud_linea;
        }
        
        pos_original = fin_linea + 1; // Saltar el \0
    }
    
    // Terminar el string
    buffer_procesado[pos_procesado] = '\0';
    
    // Mostrar el resultado procesado
    if (pos_procesado > 0) {
        printf("%s\n", buffer_procesado);
    } else {
        printf("(Sin datos visibles)\n");
    }
    
    free(buffer_procesado);
    printf("────────────────────────────────────────────────────────────────────────────────\n");
    printf("\n");
}

void procesar_mensaje_lectura(t_worker* worker) {
    // Consumir el paquete que contiene query_id
    t_list* elementos = recibir_paquete(logger, worker->socket_worker);
    
    if (elementos == NULL || list_size(elementos) == 0) {
        log_error(logger, "Error al recibir paquete MENSAJE_LECTURA del Worker %d", worker->worker_id);
        if (elementos) list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    
    // Extraer query_id del primer elemento
    uint32_t query_id_notif;
    void* elem = list_get(elementos, 0);
    memcpy(&query_id_notif, elem, sizeof(uint32_t));
    
    log_info(logger, "Worker %d notifica inicio de operación READ - Query %u", 
             worker->worker_id, query_id_notif);
    
    list_destroy_and_destroy_elements(elementos, free);
}

void procesar_resultado_read(t_worker* worker) {
    log_info(logger, "════════════════════════════════════════════════════════════════════");
    log_info(logger, "📥 Procesando RESULTADO_READ del Worker %d", worker->worker_id);
    log_info(logger, "════════════════════════════════════════════════════════════════════");
    
    // ✅ 1. VERIFICAR SI EL WORKER ESTÁ EN DESALOJO
    pthread_mutex_lock(&mutex_workers);
    bool en_desalojo = worker->en_desalojo;
    bool ocupado = worker->ocupado;
    int query_esperada = worker->query_actual;
    pthread_mutex_unlock(&mutex_workers);
    
    if (en_desalojo) {
        log_warning(logger, "⚠️ Ignorando RESULTADO_READ - Worker %d está siendo desalojado", 
                   worker->worker_id);
        
        // Consumir y descartar el paquete completo para limpiar el socket
        t_list* elementos_descarte = recibir_paquete(logger, worker->socket_worker);
        if (elementos_descarte) {
            log_info(logger, "🧹 Descartados %d elementos de worker en desalojo", 
                    list_size(elementos_descarte));
            list_destroy_and_destroy_elements(elementos_descarte, free);
        }
        return;
    }
    
    // ✅ 2. VERIFICAR QUE EL WORKER TENGA UNA QUERY VÁLIDA
    if (!ocupado || query_esperada == -1) {
        log_warning(logger, "⚠️ Worker %d envía RESULTADO_READ sin query activa", 
                   worker->worker_id);
        
        // Consumir el paquete para evitar desincronización
        t_list* elementos = recibir_paquete(logger, worker->socket_worker);
        if (elementos) {
            log_info(logger, "🧹 Descartados %d elementos de query inexistente", 
                    list_size(elementos));
            list_destroy_and_destroy_elements(elementos, free);
        }
        return;
    }
    
    // ✅ 3. RECIBIR PAQUETE CON VERIFICACIÓN DE INTEGRIDAD
    log_debug(logger, "Recibiendo paquete RESULTADO_READ del Worker %d...", worker->worker_id);
    
    t_list* elementos = recibir_paquete(logger, worker->socket_worker);
    
    if (elementos == NULL) {
        log_error(logger, "❌ Error al recibir paquete del Worker %d (lista nula)", 
                 worker->worker_id);
        return;
    }
    
    if (list_size(elementos) < 4) {
        log_error(logger, "❌ Paquete incompleto del Worker %d: esperaba 4 elementos, recibió %d", 
                 worker->worker_id, list_size(elementos));
        list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    
    // ✅ 4. VALIDAR QUERY_ID ANTES DE PROCESAR
    uint32_t query_id_recibido;
    void* elem0 = list_get(elementos, 0);
    
    if (elem0 == NULL) {
        log_error(logger, "❌ Elemento 0 (query_id) es NULL");
        list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    
    memcpy(&query_id_recibido, elem0, sizeof(uint32_t));
    
    // Verificar que coincida con la query esperada
    if ((uint32_t)query_esperada != query_id_recibido) {
        log_warning(logger, "⚠️ Query ID no coincide: Worker %d esperaba %d, recibió %u", 
                   worker->worker_id, query_esperada, query_id_recibido);
        
        // Verificar si es una query desalojada recientemente
        pthread_mutex_lock(&mutex_queries);
        t_query* query = buscar_query_por_id_unsafe(query_id_recibido);
        bool query_desalojada = (query != NULL && query->estado == QUERY_READY && 
                               query->worker_asignado == -1);
        pthread_mutex_unlock(&mutex_queries);
        
        if (query_desalojada) {
            log_info(logger, "ℹ️ Resultado de query %u desalojada, descartando", query_id_recibido);
            list_destroy_and_destroy_elements(elementos, free);
            return;
        }
        
        // Continuar procesando pero con advertencia
        log_warning(logger, "⚠️ Procesando resultado con Query ID inesperado");
    }
    
    // ✅ 5. EXTRAER DATOS CON VALIDACIÓN
    char* file_tag_orig = (char*)list_get(elementos, 1);
    if (file_tag_orig == NULL) {
        log_error(logger, "❌ Elemento 1 (file_tag) es NULL");
        list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    
    char* file_tag = strdup(file_tag_orig);
    if (file_tag == NULL) {
        log_error(logger, "❌ Error al duplicar file_tag");
        list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    
    uint32_t size_datos;
    void* elem2 = list_get(elementos, 2);
    if (elem2 == NULL) {
        log_error(logger, "❌ Elemento 2 (size) es NULL");
        free(file_tag);
        list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    
    memcpy(&size_datos, elem2, sizeof(uint32_t));
    
    // ✅ 6. VALIDAR TAMAÑO DE DATOS
    if (size_datos == 0) {
        log_warning(logger, "⚠️ Worker %d envió READ con tamaño 0", worker->worker_id);
        // Continuar procesando (puede ser READ vacío)
    } else if (size_datos > 1048576) { // 1MB máximo
        log_error(logger, "❌ Tamaño de datos excesivo: %u bytes (máximo 1MB)", size_datos);
        free(file_tag);
        list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    
    char* datos_leidos_orig = (char*)list_get(elementos, 3);
    if (size_datos > 0 && datos_leidos_orig == NULL) {
        log_error(logger, "❌ Tamaño > 0 pero datos son NULL");
        free(file_tag);
        list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    
    // ✅ 7. COPIAR DATOS DE FORMA SEGURA
    char* datos_copia = NULL;
    
    if (size_datos > 0) {
        datos_copia = malloc(size_datos + 1);
        if (datos_copia == NULL) {
            log_error(logger, "❌ Error al allocar %u bytes para datos", size_datos + 1);
            free(file_tag);
            list_destroy_and_destroy_elements(elementos, free);
            return;
        }
        
        memcpy(datos_copia, datos_leidos_orig, size_datos);
        datos_copia[size_datos] = '\0'; // Asegurar terminación nula
    } else {
        // Para tamaño 0, crear string vacío
        datos_copia = malloc(1);
        if (datos_copia) {
            datos_copia[0] = '\0';
        }
    }
    
    // ✅ 8. LIBERAR LISTA ORIGINAL (ya copiamos todo lo necesario)
    list_destroy_and_destroy_elements(elementos, free);
    
    // ✅ 9. REGISTRAR LOG DE LECTURA
    logging_envio_lectura(query_id_recibido, worker->worker_id);
    
    // ✅ 10. MOSTRAR RESULTADO EN CONSOLA
    if (size_datos > 0 && datos_copia != NULL) {
        mostrar_resultado_read_consola(query_id_recibido, worker->worker_id, 
                                      file_tag, size_datos, datos_copia);
        
        // Log informativo
        uint32_t bytes_a_loguear = (size_datos < 100) ? size_datos : 100;
        char preview[101];
        strncpy(preview, datos_copia, bytes_a_loguear);
        preview[bytes_a_loguear] = '\0';
        
        log_info(logger, "✅ READ completado - Query %u | Worker %d | File: %s | Tamaño: %u bytes", 
                 query_id_recibido, worker->worker_id, file_tag, size_datos);
        
        log_debug(logger, "📄 Preview (primeros %u bytes): '%s'", bytes_a_loguear, preview);
    } else {
        log_info(logger, "✅ READ completado (vacío) - Query %u | Worker %d | File: %s", 
                 query_id_recibido, worker->worker_id, file_tag);
        
        // Mostrar consola con mensaje informativo
        char* mensaje_vacio = "[No se encontraron datos]";
        mostrar_resultado_read_consola(query_id_recibido, worker->worker_id, 
                                      file_tag, strlen(mensaje_vacio), mensaje_vacio);
    }
    
    // ✅ 11. LIBERAR MEMORIA
    if (datos_copia) {
        free(datos_copia);
    }
    free(file_tag);
    
    log_info(logger, "════════════════════════════════════════════════════════════════════");
    log_info(logger, "✅ RESULTADO_READ procesado exitosamente - Worker %d", worker->worker_id);
    log_info(logger, "════════════════════════════════════════════════════════════════════");
}

void procesar_end_worker(t_worker* worker) {
    log_info(logger, "═══════════════════════════════════════════════");
    log_info(logger, "Worker %d envió END para query %d", worker->worker_id, worker->query_actual);
    log_info(logger, "═══════════════════════════════════════════════");
    
    int query_id_finalizada = worker->query_actual;

    // Si no hay query asignada, solo informar y salir
    if (query_id_finalizada == -1) {
        log_info(logger, "Worker %d envió END sin query activa - Ignorando", worker->worker_id);
        return;
    }
    
    // Verificar si la query fue recientemente desalojada
    bool fue_desalojada = false;
    
    pthread_mutex_lock(&mutex_desalojadas);
    for (int i = 0; i < list_size(lista_queries_desalojadas); i++) {
        t_query_desalojada* ctx = list_get(lista_queries_desalojadas, i);
        if (ctx->query->query_id == query_id_finalizada) {
            fue_desalojada = true;
            log_info(logger, "Query %d fue desalojada recientemente, ignorando END", 
                     query_id_finalizada);
            break;
        }
    }
    pthread_mutex_unlock(&mutex_desalojadas);
    
    if (fue_desalojada) {
        return;
    }
    
    // 1. LIBERAR WORKER INMEDIATAMENTE
    worker->ocupado = false;
    worker->query_actual = -1;
    log_info(logger, "Worker %d marcado como LIBRE", worker->worker_id);
    
    // 2. PROCESAR FINALIZACIÓN DE QUERY
    LOCK_QUERIES();
    t_query* query = buscar_query_por_id_unsafe(query_id_finalizada);
    
    if (query != NULL) {
        log_info(logger, "Query %d encontrada, finalizando por END", query->query_id);
        
        logging_finalizacion_query(query->query_id, worker->worker_id);

        // Finalizar la query exitosamente
        finalizar_query(query, "Query finalizada con END");
        
        // Remover de lista_queries_ready si está ahí
        list_remove_element(lista_queries_ready, query);
        
        // Remover de lista_todas_queries (si corresponde según tu lógica)
        // list_remove_element(lista_todas_queries, query);
        
        log_info(logger, "Query %d finalizada exitosamente", query->query_id);
    } else {
        log_warning(logger, "Query %d no encontrada al procesar END (ya finalizada anteriormente)", 
                   query_id_finalizada);
    }
    
    UNLOCK_QUERIES();
    
    // 3. REVISAR SI HAY QUERIES DESALOJADAS PENDIENTES
    bool hay_desalojadas_pendientes = false;
    LOCK_DESALOJADAS();
    
    if (!list_is_empty(lista_queries_desalojadas)) {
        hay_desalojadas_pendientes = true;
        log_info(logger, "🔍 Hay %d queries desalojadas pendientes", list_size(lista_queries_desalojadas));
        
        // Tomar la query desalojada de mayor prioridad (primera en la lista ordenada)
        t_query_desalojada* contexto = list_get(lista_queries_desalojadas, 0);
        
        LOCK_QUERIES();
        
        // Restaurar estado de la query desalojada
        contexto->query->pc = contexto->pc_guardado;
        contexto->query->estado = QUERY_READY;
        contexto->query->worker_asignado = -1;
        contexto->query->ciclos_en_ready = 0;
        
        // Agregar a READY manteniendo orden de prioridad
        bool agregada = false;
        for (int i = 0; i < list_size(lista_queries_ready); i++) {
            t_query* q = list_get(lista_queries_ready, i);
            if (contexto->query->prioridad < q->prioridad) {
                list_add_in_index(lista_queries_ready, i, contexto->query);
                agregada = true;
                break;
            }
        }
        
        if (!agregada) {
            list_add(lista_queries_ready, contexto->query);
        }
        
        log_info(logger, "🔄 Query %d restaurada desde desalojo (PC=%d, prioridad=%d)",
                contexto->query->query_id, contexto->query->pc, contexto->query->prioridad);
        
        // Liberar contexto
        free(contexto);
        list_remove(lista_queries_desalojadas, 0);
        
        UNLOCK_QUERIES();
    }
    
    UNLOCK_DESALOJADAS();
    
    // 4. CONTAR WORKERS LIBRES Y QUERIES PENDIENTES
    LOCK_WORKERS();
    LOCK_QUERIES();
    
    int workers_libres = 0;
    int workers_total = list_size(lista_workers);
    int queries_ready = list_size(lista_queries_ready);
    
    log_info(logger, "Estado de Workers:");
    for (int i = 0; i < workers_total; i++) {
        t_worker* w = list_get(lista_workers, i);
        log_info(logger, "   - Worker %d: conectado=%s, ocupado=%s, query=%d",
                 w->worker_id,
                 w->conectado ? "SI" : "NO",
                 w->ocupado ? "SI" : "NO",
                 w->query_actual);
        
        if (!w->ocupado && w->conectado) {
            workers_libres++;
        }
    }
    
    UNLOCK_QUERIES();
    UNLOCK_WORKERS();
    
    log_info(logger, "Estado actual:");
    log_info(logger, "   - Queries en READY: %d", queries_ready);
    log_info(logger, "   - Workers libres: %d de %d", workers_libres, workers_total);
    log_info(logger, "   - Queries desalojadas pendientes: %s", 
             hay_desalojadas_pendientes ? "SI" : "NO");
    
    // 5. FORZAR REPLANIFICACIÓN MÚLTIPLE SI ES NECESARIO
    if (queries_ready > 0 && workers_libres > 0) {
        log_info(logger, "═══════════════════════════════════════════════");
        log_info(logger, "INICIANDO REPLANIFICACIÓN POST-END");
        log_info(logger, "═══════════════════════════════════════════════");
        
        // Planificar tantas veces como sea necesario
        int planificaciones = (queries_ready < workers_libres) ? queries_ready : workers_libres;
        
        for (int i = 0; i < planificaciones; i++) {
            log_info(logger, "Planificación %d de %d", i + 1, planificaciones);
            planificar_siguiente_query();
            
            // Pequeño delay para evitar race conditions
            if (i < planificaciones - 1) {
                usleep(10000); // 10ms
            }
        }
        
        log_info(logger, "Completadas %d planificaciones", planificaciones);
    } else if (queries_ready > 0) {
        log_warning(logger, "Hay %d queries pendientes pero NO hay workers libres", queries_ready);
    } else {
        log_info(logger, "No hay queries pendientes - sistema en espera");
    }
    
    log_info(logger, "═══════════════════════════════════════════════");
    log_info(logger, "END procesado completamente para Worker %d", worker->worker_id);
    log_info(logger, "═══════════════════════════════════════════════");
}


void manejar_desconexion_worker_inmediata(t_worker* worker) {
    log_warning(logger, "════════════════════════════════════════════════════════");
    log_warning(logger, "DESCONEXIÓN DETECTADA - Worker %d", worker->worker_id);
    log_warning(logger, "════════════════════════════════════════════════════════");
    
    int query_actual = worker->query_actual;
    bool tenia_query = worker->ocupado && query_actual != -1;
    
    // Marcar worker como desconectado INMEDIATAMENTE
    worker->conectado = false;
    worker->ocupado = false;
    
    if (tenia_query) {
        log_warning(logger, "Worker %d estaba ejecutando Query %d", worker->worker_id, query_actual);
        
        // Reasignar la query a READY
        pthread_mutex_lock(&mutex_queries);
        t_query* query = buscar_query_por_id_unsafe(query_actual);
        
        if (query != NULL && query->estado == QUERY_EXEC) {
            log_warning(logger, " Devolviendo Query %d a READY por desconexión de Worker %d",
                       query->query_id, worker->worker_id);
            
            // Resetear query para reasignación
            query->estado = QUERY_READY;
            query->worker_asignado = -1;
            query->pc = 0; // Reiniciar desde el inicio
            query->ciclos_en_ready = 0;
            
            // Verificar que no esté duplicada en READY
            bool ya_existe = false;
            for (int i = 0; i < list_size(lista_queries_ready); i++) {
                t_query* q = list_get(lista_queries_ready, i);
                if (q->query_id == query->query_id) {
                    ya_existe = true;
                    break;
                }
            }
            
            if (!ya_existe) {
                list_add(lista_queries_ready, query);
                log_info(logger, "Query %d reingresada a READY (total: %d queries)", 
                         query->query_id, list_size(lista_queries_ready));
            }
        }
        pthread_mutex_unlock(&mutex_queries);
    }
    
    // Liberar worker_actual
    worker->query_actual = -1;

    logging_desconexion_worker(worker, query_actual);
    
    // Contar workers activos restantes
    pthread_mutex_lock(&mutex_workers);
    int workers_activos = 0;
    for (int i = 0; i < list_size(lista_workers); i++) {
        t_worker* w = list_get(lista_workers, i);
        if (w->conectado) workers_activos++;
    }
    pthread_mutex_unlock(&mutex_workers);
    
    log_warning(logger, "Workers activos restantes: %d", workers_activos);
    
    // FORZAR REPLANIFICACIÓN INMEDIATA SI HAY QUERIES PENDIENTES
    pthread_mutex_lock(&mutex_queries);
    int queries_pendientes = list_size(lista_queries_ready);
    pthread_mutex_unlock(&mutex_queries);
    
    if (queries_pendientes > 0 && workers_activos > 0) {
        log_warning(logger, "════════════════════════════════════════════════════════");
        log_warning(logger, "REPLANIFICANDO INMEDIATAMENTE");
        log_warning(logger, "   - Queries pendientes: %d", queries_pendientes);
        log_warning(logger, "   - Workers disponibles: %d", workers_activos);
        log_warning(logger, "════════════════════════════════════════════════════════");
        
        // Planificar inmediatamente
        planificar_siguiente_query();
    } else if (queries_pendientes > 0) {
        log_error(logger, " HAY %d QUERIES PENDIENTES PERO NO HAY WORKERS ACTIVOS", 
                  queries_pendientes);
    }
    
    log_warning(logger, "════════════════════════════════════════════════════════");
    log_warning(logger, "Manejo de desconexión completado para Worker %d", worker->worker_id);
    log_warning(logger, "════════════════════════════════════════════════════════");
}


// Thread de procesamiento de mensajes del Worker con checkpoints
void procesar_mensajes_worker(t_worker* worker) {
    bool seguir_procesando = true;
    int worker_index = worker->worker_id - 1;
    
    log_info(logger, "══════════════════════════════════════════════════════════════════");
    log_info(logger, "Iniciando procesamiento de mensajes del Worker %d", worker->worker_id);
    log_info(logger, "══════════════════════════════════════════════════════════════════");
    
    // Configurar timeout para recv
    struct timeval timeout;
    timeout.tv_sec = 1;
    timeout.tv_usec = 0;
    setsockopt(worker->socket_worker, SOL_SOCKET, SO_RCVTIMEO, 
              &timeout, sizeof(timeout));
    
    while (seguir_procesando && worker->conectado && sistema_activo) {
        
        // ═══════════════════════════════════════════════════════════════
        // CHECKPOINT: VERIFICAR SI EL THREAD DEBE ESTAR PAUSADO
        // ═══════════════════════════════════════════════════════════════
        pthread_mutex_lock(&mutex_pausa_worker_thread);
        while (pausa_workers_activa[worker_index]) {
            log_info(logger, "⏸️  Thread Worker %d pausado - Esperando señal", 
                    worker->worker_id);
            pthread_cond_wait(&cond_reanudar_worker_thread, 
                            &mutex_pausa_worker_thread);
            log_info(logger, "▶️  Thread Worker %d reanudado", worker->worker_id);
        }
        pthread_mutex_unlock(&mutex_pausa_worker_thread);
        
        // ═══════════════════════════════════════════════════════════════
        // VERIFICAR SI ESTÁ EN DESALOJO (DOBLE SEGURIDAD)
        // ═══════════════════════════════════════════════════════════════
        pthread_mutex_lock(&mutex_workers);
        bool en_desalojo = worker->en_desalojo;
        pthread_mutex_unlock(&mutex_workers);
        
        if (en_desalojo) {
            usleep(100000); // 100ms
            continue;
        }
        
        // ═══════════════════════════════════════════════════════════════
        // RECIBIR CÓDIGO DE OPERACIÓN
        // ═══════════════════════════════════════════════════════════════
        op_code cod_op;
        ssize_t bytes = recv(worker->socket_worker, &cod_op, 
                            sizeof(op_code), MSG_WAITALL);
        
        if (bytes <= 0) {
            if (bytes == 0) {
                log_warning(logger, "Worker %d cerró la conexión", worker->worker_id);
                manejar_desconexion_worker_inmediata(worker);
                break;
            } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
                continue; // Timeout, continuar
            } else {
                log_error(logger, "Worker %d: error en recv(): %s", 
                         worker->worker_id, strerror(errno));
                manejar_desconexion_worker_inmediata(worker);
                break;
            }
        }
        
        // ═══════════════════════════════════════════════════════════════
        // VALIDAR CÓDIGO DE OPERACIÓN
        // ═══════════════════════════════════════════════════════════════
        if (cod_op < 100 || cod_op > 400) {
            // Verificar nuevamente si está en desalojo
            pthread_mutex_lock(&mutex_pausa_worker_thread);
            bool pausado = pausa_workers_activa[worker_index];
            pthread_mutex_unlock(&mutex_pausa_worker_thread);
            
            if (pausado) {
                log_warning(logger, "⚠️ Worker %d en pausa - ignorando código %d", 
                          worker->worker_id, cod_op);
                continue;
            }
            
            log_error(logger, "❌ Código inválido del Worker %d: %d", 
                     worker->worker_id, cod_op);
            
            // Limpiar buffer de entrada
            char basura[4096];
            int limpiados = 0;
            ssize_t n;
            do {
                n = recv(worker->socket_worker, basura, sizeof(basura), MSG_DONTWAIT);
                if (n > 0) limpiados += n;
            } while (n > 0 && limpiados < 8192);
            
            continue;
        }
        
        log_info(logger, "📨 Worker %d envió cod_op: %d", worker->worker_id, cod_op);
        
        // ═══════════════════════════════════════════════════════════════
        // PROCESAR MENSAJE SEGÚN TIPO
        // ═══════════════════════════════════════════════════════════════
        switch (cod_op) {
            case MENSAJE_LECTURA:
                log_info(logger, "Procesando MENSAJE_LECTURA del Worker %d", worker->worker_id);
                procesar_mensaje_lectura(worker);
                break;
                
            case RESULTADO_READ:
                log_info(logger, "Procesando RESULTADO_READ del Worker %d", worker->worker_id);
                procesar_resultado_read(worker);
                break;
            
            case QUERY_FINALIZADA:
                log_info(logger, "Procesando QUERY_FINALIZADA del Worker %d", worker->worker_id);
                procesar_finalizacion_worker(worker);
                break;
            
            case ERROR_EJECUCION:
                log_info(logger, "Procesando ERROR_EJECUCION del Worker %d", worker->worker_id);
                procesar_error_worker(worker);
                break;
            
            case END:
                log_info(logger, "Procesando END del Worker %d", worker->worker_id);
                procesar_end_worker(worker);
                break;
                
            default:
                log_warning(logger, "⚠️ Código no manejado del Worker %d: %d", 
                          worker->worker_id, cod_op);
                break;
        }
        
        usleep(5000); // 5ms entre mensajes
    }
    
    log_info(logger, "═════════════════════════════════════════════════════════════");
    log_info(logger, "Finalizando procesamiento del Worker %d", worker->worker_id);
    log_info(logger, "═════════════════════════════════════════════════════════════");
}

void procesar_mensajes_worker_v2(t_worker* worker) {
    bool seguir_procesando = true;
    int worker_index = worker->worker_id - 1;
    
    log_info(logger, "══════════════════════════════════════════════════════════════════");
    log_info(logger, "Iniciando procesamiento de mensajes del Worker %d", worker->worker_id);
    log_info(logger, "══════════════════════════════════════════════════════════════════");
    
    // Configurar timeout
    struct timeval timeout;
    timeout.tv_sec = 1;
    timeout.tv_usec = 0;
    setsockopt(worker->socket_worker, SOL_SOCKET, SO_RCVTIMEO, 
              &timeout, sizeof(timeout));
    
    while (seguir_procesando && worker->conectado && sistema_activo) {
        
        // ═══════════════════════════════════════════════════════════════
        // CHECKPOINT: VERIFICAR PAUSA
        // ═══════════════════════════════════════════════════════════════
        pthread_mutex_lock(&mutex_pausa_worker_thread);
        while (pausa_workers_activa[worker_index]) {
            log_info(logger, "⏸️  Thread Worker %d pausado - Esperando señal", 
                    worker->worker_id);
            
            // Esperar con timeout
            struct timespec ts;
            clock_gettime(CLOCK_REALTIME, &ts);
            ts.tv_sec += 5; // Timeout de 5 segundos
            
            int ret = pthread_cond_timedwait(&cond_reanudar_worker_thread, 
                                            &mutex_pausa_worker_thread, &ts);
            
            if (ret == ETIMEDOUT) {
                log_warning(logger, "⚠️ Timeout esperando reanudación - verificando...");
                // Volver a verificar condición
                if (!pausa_workers_activa[worker_index]) {
                    break;
                }
            }
            
            log_info(logger, "▶️  Thread Worker %d reanudado", worker->worker_id);
        }
        pthread_mutex_unlock(&mutex_pausa_worker_thread);
        
        // ═══════════════════════════════════════════════════════════════
        // VERIFICAR DESALOJO (DOBLE SEGURIDAD)
        // ═══════════════════════════════════════════════════════════════
        pthread_mutex_lock(&mutex_workers);
        bool en_desalojo = worker->en_desalojo;
        pthread_mutex_unlock(&mutex_workers);
        
        if (en_desalojo) {
            log_debug(logger, "Worker %d en desalojo, esperando...", worker->worker_id);
            usleep(100000); // 100ms
            continue;
        }
        
        // ═══════════════════════════════════════════════════════════════
        // RECIBIR CÓDIGO DE OPERACIÓN
        // ═══════════════════════════════════════════════════════════════
        op_code cod_op;
        ssize_t bytes = recv(worker->socket_worker, &cod_op, 
                            sizeof(op_code), MSG_WAITALL);
        
        if (bytes <= 0) {
            if (bytes == 0) {
                log_warning(logger, "Worker %d cerró la conexión", worker->worker_id);
                manejar_desconexion_worker_inmediata(worker);
                break;
            } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
                // Timeout normal, continuar
                continue;
            } else {
                log_error(logger, "Worker %d: error en recv(): %s", 
                         worker->worker_id, strerror(errno));
                manejar_desconexion_worker_inmediata(worker);
                break;
            }
        }
        
        // ═══════════════════════════════════════════════════════════════
        // VALIDAR Y PROCESAR MENSAJE
        // ═══════════════════════════════════════════════════════════════
        if (cod_op < 100 || cod_op > 400) {
            // Verificar nuevamente si está pausado
            pthread_mutex_lock(&mutex_pausa_worker_thread);
            bool pausado = pausa_workers_activa[worker_index];
            pthread_mutex_unlock(&mutex_pausa_worker_thread);
            
            if (pausado) {
                log_warning(logger, "⚠️ Worker %d pausado - ignorando código %d", 
                          worker->worker_id, cod_op);
                continue;
            }
            
            log_error(logger, "❌ Código inválido: %d", cod_op);
            
            // Limpiar buffer
            char basura[4096];
            int limpiados = 0;
            ssize_t n;
            do {
                n = recv(worker->socket_worker, basura, sizeof(basura), MSG_DONTWAIT);
                if (n > 0) limpiados += n;
            } while (n > 0 && limpiados < 8192);
            
            continue;
        }
        
        log_info(logger, "📨 Worker %d envió: %d", worker->worker_id, cod_op);
        
        // Procesar según tipo
        switch (cod_op) {
            case MENSAJE_LECTURA:
                procesar_mensaje_lectura(worker);
                break;
                
            case RESULTADO_READ:
                procesar_resultado_read(worker);
                break;
            
            case QUERY_FINALIZADA:
                procesar_finalizacion_worker(worker);
                break;
            
            case ERROR_EJECUCION:
                procesar_error_worker(worker);
                break;
            
            case END:
                procesar_end_worker(worker);
                break;
                
            default:
                log_warning(logger, "⚠️ Código no manejado: %d", cod_op);
                break;
        }
        
        usleep(5000); // 5ms entre mensajes
    }
    
    log_info(logger, "═════════════════════════════════════════════════════════════");
    log_info(logger, "Finalizando procesamiento del Worker %d", worker->worker_id);
    log_info(logger, "═════════════════════════════════════════════════════════════");
}

void procesar_lectura_worker(t_log* logger, t_worker* worker, void* buffer) {
    log_info(logger, "Worker %d notifica inicio de operación READ - Query %d", worker->worker_id, worker->query_actual);

    // Liberar buffer
    if (buffer != NULL) {
        free(buffer);
    }
}

void procesar_finalizacion_worker(t_worker* worker) {
    log_info(logger, "Procesando finalización de query del Worker %d", worker->worker_id);
    
    pthread_mutex_lock(&mutex_queries);
    t_query* query = buscar_query_por_id(worker->query_actual);
    
    // Si el worker ya está libre, ignorar este mensaje
    if (!worker->ocupado) {
        log_info(logger, "Worker %d ya está libre, ignorando QUERY_FINALIZADA", worker->worker_id);
        return;
    }
    

    if (query != NULL && !query->cancelada) {
        // Enviar confirmación al Worker
        enviar_ok(worker->socket_worker);
        
        // Finalizar la query
        finalizar_query(query, "Query ejecutada correctamente");
        
        log_info(logger, "Query %d finalizada exitosamente", query->query_id);
    } else {
        log_warning(logger, "No se pudo finalizar query - no encontrada o cancelada");
        // Enviar error al Worker
        int error = htonl(OP_ERROR);
        send(worker->socket_worker, &error, sizeof(int), MSG_NOSIGNAL);
    }
    
    pthread_mutex_unlock(&mutex_queries);
    
    worker->ocupado = false;
    worker->query_actual = -1;
    
    // Planificar siguiente query
    planificar_siguiente_query();
}

void eliminar_worker(t_worker* worker) {
    if (worker != NULL) {
        worker->conectado = false;
        list_remove_element(lista_workers, worker);
        close(worker->socket_worker);
        free(worker);
    }
}

void procesar_error_worker(t_worker* worker) {
    log_info(logger, "Procesando error del Worker %d", worker->worker_id);
    
    // Recibir el paquete completo usando la función correcta
    t_list* elementos = recibir_paquete(logger, worker->socket_worker);
    
    if (elementos == NULL || list_size(elementos) == 0) {
        log_error(logger, "Error al recibir paquete de error del Worker %d", worker->worker_id);
        if (elementos) list_destroy_and_destroy_elements(elementos, free);
        return;
    }
    
    // Extraer mensaje de error
    char* mensaje_error = NULL;
    if (list_size(elementos) > 0) {
        void* elem = list_get(elementos, 0);
        mensaje_error = strdup((char*)elem);
    } else {
        mensaje_error = strdup("Error desconocido");
    }
    
    log_error(logger, "Error del Worker %d: %s", worker->worker_id, mensaje_error);
    
    pthread_mutex_lock(&mutex_queries);
    t_query* query = buscar_query_por_id(worker->query_actual);
    
    if (query != NULL) {
        log_error(logger, "Error en ejecución de Query %d: %s", query->query_id, mensaje_error);
        
        // Finalizar la query con estado de error
        query->estado = QUERY_EXIT;
        
        // Enviar notificación al Query Control
        if (query->socket_query_control != -1) {
            enviar_finalizacion_a_query_control(query->socket_query_control, mensaje_error);
        }
        
        // Remover de listas activas
        list_remove_element(lista_queries_ready, query);
        
        logging_finalizacion_query(query->query_id, worker->worker_id);
    } else {
        log_error(logger, "No se encontró query para error del Worker %d", worker->worker_id);
    }
    
    pthread_mutex_unlock(&mutex_queries);
    
    // Liberar worker
    worker->ocupado = false;
    worker->query_actual = -1;
    
    // Liberar memoria
    free(mensaje_error);
    list_destroy_and_destroy_elements(elementos, free);
    
    // Planificar siguiente query
    planificar_siguiente_query();
}


// COMUNICACIÓN QUERY CONTROL
void enviar_query_a_ejecutar(t_worker* worker, t_query* query) {
    log_info(logger, "📤 ENVIANDO QUERY %d AL WORKER %d", query->query_id, worker->worker_id);

    op_code cod_op = EJECUTAR_QUERY;
    ssize_t sent = send(worker->socket_worker, &cod_op, sizeof(op_code), MSG_NOSIGNAL);
    if (sent != sizeof(op_code)) {
        log_error(logger, "Error enviando código de operación");
        return;
    }
    
    // ⚠️ **CORREGIDO**: Enviar todos los datos en formato NETWORK
    // 1. query_id (int)
    int query_id_net = htonl(query->query_id);
    sent = send(worker->socket_worker, &query_id_net, sizeof(int), MSG_NOSIGNAL);
    
    // 2. pc (int)
    int pc_net = htonl(query->pc);
    sent = send(worker->socket_worker, &pc_net, sizeof(int), MSG_NOSIGNAL);
    
    // 3. tamaño del path (uint32_t)
    uint32_t tam_path = strlen(query->path_query) + 1;
    uint32_t tam_path_net = htonl(tam_path);
    sent = send(worker->socket_worker, &tam_path_net, sizeof(uint32_t), MSG_NOSIGNAL);
    
    // 4. path (string)
    sent = send(worker->socket_worker, query->path_query, tam_path, MSG_NOSIGNAL);
    
    log_info(logger, "✅ Query %d enviada exitosamente al Worker %d", 
             query->query_id, worker->worker_id);
}

void solicitar_desalojo_worker(t_worker* worker) {
    op_code cod_op = DESALOJAR_QUERY;
    send(worker->socket_worker, &cod_op, sizeof(op_code), MSG_NOSIGNAL);
}

int recibir_contexto_desalojo(t_worker* worker) {
    int pc;
    ssize_t bytes = recv(worker->socket_worker, &pc, sizeof(int), MSG_WAITALL);
    
    if (bytes <= 0) {
        log_error(logger, "Error al recibir contexto de desalojo del Worker %d", worker->worker_id);
        return 0;
    }
    
    return pc;
}

void enviar_finalizacion_a_query_control(int socket_qc, const char* motivo) {
    op_code cod_op = QUERY_FINALIZADA;
    send(socket_qc, &cod_op, sizeof(op_code), MSG_NOSIGNAL);
    
    uint32_t tam_motivo = strlen(motivo);
    send(socket_qc, &tam_motivo, sizeof(uint32_t), MSG_NOSIGNAL);
    send(socket_qc, motivo, tam_motivo, MSG_NOSIGNAL);
}


// LOGGING
void logging_conexion_query_control(t_query* query) {
    pthread_mutex_lock(&mutex_workers);
    int cantidad_workers = list_size(lista_workers);
    pthread_mutex_unlock(&mutex_workers);
    
    log_info(logger, "## Se conecta un Query Control para ejecutar la Query %s con prioridad %d - Id asignado: %d. Nivel multiprocesamiento %d",
             query->path_query, query->prioridad, query->query_id, cantidad_workers);
}

void logging_conexion_worker(t_worker* worker) {
    pthread_mutex_lock(&mutex_workers);
    int cantidad_workers = list_size(lista_workers);
    pthread_mutex_unlock(&mutex_workers);
    
    log_info(logger, "## Se conecta el Worker %d - Cantidad total de Workers: %d",
             worker->worker_id, cantidad_workers);
}

void logging_desconexion_query_control(t_query* query) {
    pthread_mutex_lock(&mutex_workers);
    int cantidad_workers = list_size(lista_workers);
    pthread_mutex_unlock(&mutex_workers);
    
    log_info(logger, "## Se desconecta un Query Control. Se finaliza la Query %d con prioridad %d. Nivel multiprocesamiento %d",
             query->query_id, query->prioridad, cantidad_workers);
}

void logging_desconexion_worker(t_worker* worker, int query_id) {
    pthread_mutex_lock(&mutex_workers);
    int cantidad_workers = list_size(lista_workers);
    pthread_mutex_unlock(&mutex_workers);
    
    if (query_id != -1) {
        log_info(logger, "## Se desconecta el Worker %d - Se finaliza la Query %d - Cantidad total de Workers: %d",
                 worker->worker_id, query_id, cantidad_workers);
    } else {
        log_info(logger, "## Se desconecta el Worker %d - Cantidad total de Workers: %d",
                 worker->worker_id, cantidad_workers);
    }
}

void logging_envio_query(t_query* query, int worker_id) {
    printf("\n");
    printf(" ════════════════════════════════════════════════\n");
    printf("             QUERY ENVIADA A WORKER              \n");
    printf(" ════════════════════════════════════════════════\n");
    printf(" Query ID:      %-31d \n", query->query_id);
    printf(" Worker ID:     %-31d \n", worker_id);
    printf(" Prioridad:     %-31d \n", query->prioridad);
    printf(" Estado:        %-31s \n", "READY → EXEC");
    printf(" ════════════════════════════════════════════════\n");
    printf("\n");
    
    log_info(logger, "## Se envía la Query %d (%d) al Worker %d",
             query->query_id, query->prioridad, worker_id);
}

void logging_desalojo_query(t_query* query, int worker_id, const char* motivo) {
    printf("\n");
    printf("════════════════════════════════════════════════\n");
    printf("              QUERY DESALOJADA                 \n");
    printf("════════════════════════════════════════════════\n");
    printf(" Query ID:      %-31d \n", query->query_id);
    printf(" Worker ID:     %-31d \n", worker_id);
    printf(" Prioridad:     %-31d \n", query->prioridad);
    printf(" PC guardado:   %-31d \n", query->pc);
    printf(" Motivo:        %-31s \n", motivo);
    printf(" Estado:        %-31s \n", "EXEC → READY");
    printf("════════════════════════════════════════════════\n");
    printf("\n");
    
    log_info(logger, "## Se desaloja la Query %d (%d) del Worker %d - Motivo: %s",
             query->query_id, query->prioridad, worker_id, motivo);
}

void logging_finalizacion_query(int query_id, int worker_id) {
    log_info(logger, "## Se terminó la Query %d en el Worker %d",
             query_id, worker_id);
}

void logging_cambio_prioridad(int query_id, int prioridad_anterior, int prioridad_nueva) {
    log_info(logger, "## %d Cambio de prioridad: %d - %d",
             query_id, prioridad_anterior, prioridad_nueva);
}

void logging_envio_lectura(int query_id, int worker_id) {
    log_info(logger, "## Se envía un mensaje de lectura de la Query %d en el Worker %d al Query Control",
             query_id, worker_id);
}


// MAIN FUNCTION
int main(int argc, char* argv[]) {
    saludar("master");
    
    // DEBUG: Mostrar directorio actual
    char cwd[1024];
    if (getcwd(cwd, sizeof(cwd)) != NULL) {
        printf("Directorio actual: %s\n", cwd);
        fprintf(stderr, "Directorio actual: %s\n", cwd);
    }

    // Validar argumentos
    if (argc != 2) {
        fprintf(stderr, "Uso: %s [archivo_config]\n", argv[0]);
        fprintf(stderr, "Ejemplo: ./bin/master master.config\n");
        fprintf(stderr, "Ejemplo: ./bin/master ../master.config\n");
        return EXIT_FAILURE;
    }
    
    // Cargar configuración
    config_global = cargar_configuracion_master(argv[1]);
    if (config_global == NULL) {
        fprintf(stderr, "Error al cargar la configuración\n");
        return EXIT_FAILURE;
    }
    
    // Inicializar logger
    logger = log_create("master.log", "Master", true, 
                        log_level_from_string(config_global->log_level));
    
    if (logger == NULL) {
        fprintf(stderr, "Error al crear el logger\n");
        destruir_config_master(config_global);
        return EXIT_FAILURE;
    }
    
    log_info(logger, "=== Iniciando Master ===");
    log_info(logger, "Puerto de escucha: %d", config_global->puerto_escucha);
    log_info(logger, "Algoritmo de planificación: %s", config_global->algoritmo_planificacion);
    log_info(logger, "Tiempo de aging: %d ms", config_global->tiempo_aging);
    log_info(logger, "Nivel de log: %s", config_global->log_level);
    
    // Inicializar estructuras
    inicializar_estructuras_master();
    
    // Iniciar hilo de aging si está configurado
    if (config_global->tiempo_aging > 0 && 
        strcmp(config_global->algoritmo_planificacion, "PRIORIDADES") == 0) {
        pthread_create(&hilo_aging, NULL, proceso_aging, NULL);
        log_info(logger, "Hilo de aging iniciado");
    }
    
    // Iniciar servidor
    iniciar_servidor_master();
    
    // Esperar finalización del sistema
    log_info(logger, "Sistema Master finalizando...");
    
    // Limpiar recursos
    sistema_activo = false;
    if (config_global->tiempo_aging > 0 && 
        strcmp(config_global->algoritmo_planificacion, "PRIORIDADES") == 0) {
        pthread_join(hilo_aging, NULL);
    }
    
    destruir_estructuras_master();
    destruir_config_master(config_global);
    log_destroy(logger);
    
    return EXIT_SUCCESS;
}
