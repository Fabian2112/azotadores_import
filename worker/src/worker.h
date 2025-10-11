#ifndef WORKER_H_
#define WORKER_H_

#include <commons/log.h>
#include <commons/config.h>
#include <stdint.h>

// Variables globales que usa worker.c
extern t_log* logger;
extern t_config* config;
extern int socket_storage;
extern int socket_master;
extern uint32_t BLOCK_SIZE;
extern char* WORKER_ID;

// ---- Inicialización ----
void iniciar_worker(const char* config_path, const char* log_path, const char* worker_id);

// ---- Conexión y handshake con Storage ----
int conectar_storage(void);
int handshake_storage_pedir_blocksize(void);

// ---- Conexión y handshake con Master ----
int conectar_master(void);
int handshake_master_enviar_id(void);

// ---- Loop de escucha ----
void bucle_escuchar_master(void);

// ---- Finalizar ----
void finalizar_worker(void);

#endif 
