#ifndef WORKER_H_
#define WORKER_H_

#include <conexion.h>
#include <cliente.h>
#include <server.h>

// Códigos de operación
#define GET_BLOCK_SIZE 100
#define BLOCK_SIZE 101
#define HANDSHAKE_WORKER 102
#define CONFIRMATION 103
#define ASSIGN_QUERY 104

// Definir la estructura t_query
typedef struct {
    uint32_t id;
    uint32_t pc;
    char* path;
} t_query;



typedef enum {
    RECV_SUCCESS = 0,      // Datos recibidos correctamente
    RECV_DISCONNECTED = -1, // Conexión cerrada
    RECV_ERROR = -2,       // Error de red/socket
    RECV_INTERRUPTED = -3   // Interrumpido por desalojo
} recv_result_t;


typedef struct {
    pthread_mutex_t mutex;
    pthread_cond_t cond_desalojo;      // Para esperar fin de desalojo
    pthread_cond_t cond_ejecucion;
    pthread_cond_t cond_respuesta;
    pthread_cond_t cond_instruccion_completada; 

    bool ejecutando_query;
    bool ejecutando_instruccion;  
    bool query_finalizada_naturalmente;  
        
    uint32_t query_actual_id;
    uint32_t current_pc;

    bool debe_desalojar;
    bool cancelar_envios;
    bool desalojo_en_progreso;
    
    // Para sincronización de I/O
    bool esperando_respuesta_storage;  // TRUE cuando estamos en recv()
    bool respuesta_storage_lista;      // TRUE cuando llegó respuesta
    
    // Para comunicación con Master
    bool master_esperando_contexto;    // TRUE cuando Master espera PC
    uint32_t pc_a_enviar;              // PC que enviaremos al Master
    bool ejecucion_detenida;
    char* query_path;
    FILE* query_file;
    void* buffer_pendiente;
    size_t buffer_size;
    pthread_t hilo_ejecucion;
} t_worker_state;

// Variables globales que usa worker.c
extern t_log* logger;
extern t_config* config;
extern int socket_storage;
extern int socket_master;
extern uint32_t WORKER_BLOCK_SIZE;
extern char* WORKER_ID;
extern uint32_t current_pc;
extern int query_actual_id;

// Estado thread-safe del worker
extern t_worker_state* worker_state;

// FUNCIONES DE INICIALIZACIÓN
void iniciar_worker(char* config_path, char* log_path, char* worker_id);
void iniciar_logger_worker(void);
t_config* iniciar_config(char* config_path);
void iniciar_memoria(void);
void finalizar_worker(void);

// FUNCIONES DE CONEXIÓN
int conectar_storage(void);
int handshake_storage_pedir_blocksize(void);
int conectar_master(void);
int handshake_master_enviar_id(void);

bool ejecutar_READ_interruptible(uint32_t id, char* file_tag, char* direccion_str, char* size_str, uint32_t pc);

// FUNCIONES DE EJECUCIÓN (THREAD-SAFE)
 
// Hilo principal de escucha del Master
void* thread_escuchar_master(void* arg);

// Hilo de ejecución de queries
void* thread_ejecutar_query(void* arg);

// Estado del worker
void worker_state_init(void);
void worker_state_destroy(void);
void worker_state_set_ejecutando(uint32_t query_id, uint32_t pc, const char* path);
void worker_state_clear(void);
uint32_t worker_state_get_pc(void);
void worker_state_set_pc(uint32_t pc);
bool worker_state_debe_desalojar(void);
void worker_state_señalar_desalojo(void);
void worker_cancelar_mensajes_pendientes(void);

// FUNCIONES DE COMUNICACIÓN CON MASTER
void enviar_notificacion_lectura_master(uint32_t query_id);
void enviar_finalizacion_exitosa_master(uint32_t query_id);
void enviar_error_a_master(uint32_t query_id, const char* mensaje_error);

 
// FUNCIONES DE EJECUCIÓN DE QUERIES
typedef struct {
    uint32_t query_id;
    uint32_t pc_inicial;
    char* path;

} t_query_task;

void ejecutar_query_interruptible(t_query_task* task);
bool ejecutar_END(uint32_t id);


// FUNCIONES AUXILIARES
t_buffer* recibir_pagina_storage_interruptible(t_log* logger, int socket);
t_buffer* recibir_pagina_storage(t_log* logger, int socket);

#endif // WORKER_H