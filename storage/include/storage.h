#ifndef STORAGE_H
#define STORAGE_H

#include <server.h>
#include <conexion.h>
#include "bitmap.h"

#define BLOCK_FILENAME_FORMAT "block%04d.dat"
#define METADATA_FILENAME "metadata.config"
#define LOGICAL_BLOCKS_DIR "logical_blocks"
#define PHYSICAL_BLOCKS_DIR "physical_blocks"
#define FILES_DIR "files"
#define BLOCK_SIZE_BYTES 4096

typedef enum {
    WORK_IN_PROGRESS,
    COMMITED
} file_status_t;

// Estructura para worker en storage
typedef struct {
    int worker_id;
    char* worker_id_str; // ID como string (opcional)
    int socket_worker;
    bool conectado;
} t_worker_storage;

extern t_log* logger;

// Operaciones del Storage
storage_t* inicializar_storage(const char* config_path);
void storage_destroy(storage_t* storage);
void iniciar_servidor_storage();
void* atender_worker_storage(void* args);

char* recibir_string_del_worker(int socket);

int allocate_physical_block(storage_t* storage);
void free_physical_block(storage_t* storage, int block_num);
char* get_physical_block_path(storage_t* storage, int block_num);
unsigned char* calculate_block_hash(const void* data, size_t size, unsigned char* hash_out);
int find_block_by_hash(storage_t* storage, const char* hash);

int create_file_structure(storage_t* storage, const char* filename, const char* tag);
int storage_create_file(storage_t* storage, const char* filename, const char* tag);

void manejar_create_file(int socket_cliente);
void manejar_read_page(int socket_cliente);
void manejar_write_page(int socket_cliente);
void manejar_truncate_file(int socket_cliente);
void manejar_delete_file(int socket_cliente);
void manejar_tag_file(int socket_cliente);
void manejar_commit_file(int socket_cliente);
void manejar_flush_file(int socket_cliente);


// Funciones auxiliares
int initialize_fresh_storage(storage_t* storage);
int load_existing_storage(storage_t* storage);
void apply_operation_delay(storage_t* storage);
void apply_block_access_delay(storage_t* storage, size_t block_count);

#endif