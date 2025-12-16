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

typedef struct {
    uint32_t tipo;
    char** args;
    int arg_count;
} t_instruccion_v2;

typedef enum {
    WORKER_ESTADO_EJECUTANDO,
    WORKER_ESTADO_PAUSANDO,
    WORKER_ESTADO_PAUSADO,
    WORKER_ESTADO_ENVIANDO_PC,
    WORKER_ESTADO_LIBRE
} t_worker_estado;


// Definir estados de operación
typedef enum {
    OP_ESTADO_IDLE,
    OP_ESTADO_ENVIANDO_STORAGE,
    OP_ESTADO_ESPERANDO_STORAGE,
    OP_ESTADO_PROCESANDO_RESPUESTA,
    OP_ESTADO_ENVIANDO_MASTER,
    OP_ESTADO_ENVIANDO_MASTER_LECTURA
} t_estado_operacion;

typedef struct {
    int worker_id;
    char* worker_id_str;
    int socket_worker;
    bool ocupado;
    bool conectado;
    int query_actual;
    bool en_desalojo;
} t_worker;

// Variables globales
extern t_log* logger;
extern t_config* config;
extern int socket_storage;
extern int socket_master;
extern uint32_t WORKER_BLOCK_SIZE;
extern char* WORKER_ID;
extern uint32_t current_pc;

extern pthread_mutex_t mutex_desalojo;
extern pthread_mutex_t mutex_current_pc;
extern pthread_mutex_t mutex_envio_master;
extern pthread_mutex_t mutex_desalojo_completo;
extern pthread_cond_t cond_desalojo_completo;
extern bool desalojo_completado;
extern uint32_t pc_desalojo;

extern atomic_bool desalojo_activo;
extern atomic_bool desalojo_confirmado;
extern atomic_int query_actual_desalojo;
extern atomic_int estado_operacion_actual;

// ---- Inicialización ----
void iniciar_worker(char* config_path, char* log_path, char* worker_id);
void iniciar_logger_worker(void);
t_config* iniciar_config(char* config_path);
void iniciar_memoria();
void inicializar_sistema_desalojo_worker(void);

// ---- Conexión y handshake ----
int conectar_storage(void);
int handshake_storage_pedir_blocksize(void);
int conectar_master(void);
int handshake_master_enviar_id(void);

// ---- Loop de escucha ----
void bucle_escuchar_master(void);

// ---- Ejecutar Query ----
void ejecutar_query(t_query* q);
void enviar_notificacion_lectura_master(uint32_t query_id);
void enviar_finalizacion_exitosa_master(uint32_t query_id);
void enviar_error_a_master(uint32_t query_id, const char* mensaje_error);
bool ejecutar_instruccion(uint32_t id, const char* line, uint32_t pc);
void* listener_master_thread(void* arg);
void inicializar_sistema_desalojo_worker(void);
bool hay_desalojo_pendiente(void);
bool desalojo_fue_confirmado(void);
void manejar_senal_desalojo(int socket_master);
bool ejecutar_READ_con_desalojo_v2(uint32_t query_id, char* file_tag, 
                                   char* direccion_str, char* size_str);
bool ejecutar_WRITE_con_desalojo(uint32_t query_id, char* file_tag,
                                 char* direccion_str, char* contenido);
bool ejecutar_instruccion_con_desalojo(uint32_t query_id, t_instruccion* instruccion);
void manejar_asignacion_query(int socket_master);
void manejar_continuacion_query(int socket_master);
void enviar_end_a_master(uint32_t query_id);
void enviar_resultado_read_a_master(uint32_t query_id, const char* file_tag,
                                   const char* datos, uint32_t size);
void enviar_error_a_master(uint32_t query_id, const char* mensaje);

// ---- Desalojo ----
void manejar_desalojo_sincrono(void);
void enviar_pc_al_master(uint32_t pc);

// ---- Finalizar ----
void finalizar_worker(void);
void memory_destroy(void);

#endif