#include "worker.h"


int main(int argc, char* argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Uso: %s <config_path> <WORKER_ID>\n", argv[0]);
        fprintf(stderr, "Ejemplo: ./worker worker.config 1\n");
        fprintf(stderr, "Ejemplo: ./worker ../worker.config 2\n");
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

    // Paths para pasar al iniciar logger 
    iniciar_worker(cfg, "/home/utnso/Desktop/tp-2025-2c-azotadores/worker/worker.log", id);

    printf("=== INICIANDO CONEXIONES ===\n");

    // 1. Conectar al Storage
    printf("Paso 1: Conectando a Storage...\n");
    if (conectar_storage() != 0) {
        printf("ERROR: No se pudo conectar al Storage\n");
        finalizar_worker();
        return EXIT_FAILURE;
    }
    printf("✓ Conexión con Storage exitosa\n");

    // 2. Handshake con Storage
    printf("Paso 2: Handshake con Storage...\n");
    if (handshake_storage_pedir_blocksize() != 0) {
        printf("ERROR: Handshake con Storage falló\n");
        finalizar_worker();
        return EXIT_FAILURE;
    }
    printf("✓ Handshake con Storage exitoso\n");

    // 3. Inicializar memoria
    printf("Paso 3: Inicializando memoria...\n");
    iniciar_memoria();
    printf("✓ Memoria inicializada\n");

    // 4. Conectar al Master
    printf("Paso 4: Conectando a Master...\n");
    if (conectar_master() != 0) {
        printf("ERROR: No se pudo conectar al Master\n");
        finalizar_worker();
        return EXIT_FAILURE;
    }
    printf("✓ Conexión con Master exitosa\n");

    // 5. Handshake con Master
    printf("Paso 5: Handshake con Master...\n");
    if (handshake_master_enviar_id() != 0) {
        printf("ERROR: Handshake con Master falló\n");
        finalizar_worker();
        return EXIT_FAILURE;
    }
    printf("✓ Handshake con Master exitoso\n");

    printf("=== TODAS LAS CONEXIONES ESTABLECIDAS ===\n");
    
    // 6. Quedarse escuchando instrucciones del Master
    printf("Entrando en bucle de escucha del Master...\n");
    bucle_escuchar_master();

    finalizar_worker();
    return 0;
}
