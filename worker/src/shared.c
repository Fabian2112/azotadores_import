#include "worker.h"

// ================= DEFINICIÓN DE VARIABLES GLOBALES =================

// Variables globales definidas UNA SOLA VEZ
t_log* logger = NULL;
t_config* config = NULL;
int socket_storage = -1;
int socket_master = -1;
uint32_t WORKER_BLOCK_SIZE = 0;
char* WORKER_ID = NULL;
uint32_t current_pc = 0;
bool query_en_ejecucion = false;

// Mutexes inicializados UNA SOLA VEZ
pthread_mutex_t mutex_desalojo = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t mutex_current_pc = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t mutex_envio_master = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t mutex_desalojo_completo = PTHREAD_MUTEX_INITIALIZER;

// Variables de condición
pthread_cond_t cond_desalojo_completo = PTHREAD_COND_INITIALIZER;
bool desalojo_completado = false;
uint32_t pc_desalojo = 0;

// Variables atómicas
atomic_bool desalojo_activo = ATOMIC_VAR_INIT(false);
atomic_bool desalojo_confirmado = ATOMIC_VAR_INIT(false);
atomic_int query_actual_desalojo = ATOMIC_VAR_INIT(-1);
atomic_int estado_operacion_actual = ATOMIC_VAR_INIT(OP_ESTADO_IDLE);

// Variables estáticas para queryHelper.c
static pthread_mutex_t mutex_pc = PTHREAD_MUTEX_INITIALIZER;
static uint32_t pc_actual_protegido = 0;
static sem_t sem_desalojo_notificado;
static bool sem_inicializado = false;

// ================= FUNCIONES COMPARTIDAS =================

// Definición UNA SOLA VEZ de enviar_pc_al_master
void enviar_pc_al_master(uint32_t pc) {
    pthread_mutex_lock(&mutex_envio_master);
    
    uint32_t op_pc = htonl(OP_PC_DESALOJADO);
    send(socket_master, &op_pc, sizeof(uint32_t), MSG_NOSIGNAL);
    
    uint32_t pc_net = htonl(pc);
    send(socket_master, &pc_net, sizeof(uint32_t), MSG_NOSIGNAL);
    
    pthread_mutex_unlock(&mutex_envio_master);
    
    log_info(logger, "📤 PC %u enviado al Master", pc);
}

// Función para inicializar sistema de desalojo (definida UNA SOLA VEZ)
void inicializar_sistema_desalojo_worker(void) {
    if (!sem_inicializado) {
        sem_init(&sem_desalojo_notificado, 0, 0);
        sem_inicializado = true;
    }
    
    atomic_store(&desalojo_activo, false);
    atomic_store(&desalojo_confirmado, false);
    atomic_store(&query_actual_desalojo, -1);
    atomic_store(&estado_operacion_actual, OP_ESTADO_IDLE);
    
    pthread_mutex_lock(&mutex_pc);
    pc_actual_protegido = 0;
    pthread_mutex_unlock(&mutex_pc);
    
    log_info(logger, "✅ Sistema de desalojo del Worker inicializado");
}

// Funciones para manejo seguro del PC
void actualizar_pc_seguro(uint32_t nuevo_pc) {
    pthread_mutex_lock(&mutex_pc);
    pc_actual_protegido = nuevo_pc;
    pthread_mutex_unlock(&mutex_pc);
}

uint32_t obtener_pc_seguro(void) {
    pthread_mutex_lock(&mutex_pc);
    uint32_t pc = pc_actual_protegido;
    pthread_mutex_unlock(&mutex_pc);
    return pc;
}

// Funciones de verificación de desalojo
bool hay_desalojo_pendiente(void) {
    return atomic_load(&desalojo_activo);
}

bool desalojo_fue_confirmado(void) {
    return atomic_load(&desalojo_confirmado);
}

int obtener_query_desalojo_actual(void) {
    return atomic_load(&query_actual_desalojo);
}