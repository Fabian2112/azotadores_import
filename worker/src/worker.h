#ifndef WORKER_H_
#define WORKER_H_

#include <commons/log.h>
#include <commons/config.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <utils/hello.h>     
#include <utils/protocolo.h>
#include <linux/limits.h>
#include "queryHelper.h"

// Variables globales que usa worker.c
extern t_log* logger;
extern t_config* config;
extern int socket_storage;
extern int socket_master;
extern uint32_t BLOCK_SIZE_BYTES;
extern char* WORKER_ID;

// ---- Inicialización ----
void iniciar_worker(char* config_path, char* log_path, char* worker_id);
t_log* iniciar_logger(char* log_path, char* process_name);
t_config* iniciar_config(char* config_path);
void iniciar_memoria();

// ---- Conexión y handshake con Storage ----
int conectar_storage(void);
int handshake_storage_pedir_blocksize(void);

// ---- Conexión y handshake con Master ----
int conectar_master(void);
int handshake_master_enviar_id(void);

// ---- Loop de escucha ----
void bucle_escuchar_master(void);

// ---- Ejecutar Query ----
void ejecutar_query(t_query* q);

// ---- Finalizar ----
void finalizar_worker(void);

#endif 
