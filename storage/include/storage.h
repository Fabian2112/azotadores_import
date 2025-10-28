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

typedef enum {
    WORK_IN_PROGRESS,
    COMMITED
} file_status_t;

// Estructura para worker en storage
typedef struct {
    int worker_id;
    int socket_worker;
    bool conectado;
} t_worker_storage;

extern t_log* logger;

// Operaciones del Storage
storage_t* inicializar_storage(const char* config_path);
void storage_destroy(storage_t* storage);
void iniciar_servidor_storage();
void* atender_worker_storage(void* args);

int storage_create_file(storage_t* storage, const char* filename, const char* tag);
int storage_truncate_file(storage_t* storage, const char* filename, const char* tag, size_t new_size);
int storage_tag_file(storage_t* storage, const char* filename, const char* source_tag, const char* dest_tag);
int storage_commit_tag(storage_t* storage, const char* filename, const char* tag);
int storage_write_block(storage_t* storage, const char* filename, const char* tag, size_t block_num, const void* data);
int storage_read_block(storage_t* storage, const char* filename, const char* tag, size_t block_num, void* buffer);
int storage_delete_tag(storage_t* storage, const char* filename, const char* tag);

// Funciones auxiliares
int initialize_fresh_storage(storage_t* storage);
int load_existing_storage(storage_t* storage);
void apply_operation_delay(storage_t* storage);
void apply_block_access_delay(storage_t* storage, size_t block_count);

#endif