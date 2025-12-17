#include "worker.h"


int main(int argc, char* argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Uso: %s <config_path> <WORKER_ID>\n", argv[0]);
        return EXIT_FAILURE;
    }

    char* cfg = argv[1];
    char* id = argv[2];

    printf("═══════════════════════════════════════════════\n");
    printf("🚀 INICIANDO WORKER %s\n", id);
    printf("═══════════════════════════════════════════════\n");

    // ============================================
    // 1. INICIALIZACIÓN
    // ============================================
    
    printf("📁 Configuración: %s\n", cfg);
    iniciar_worker(cfg, "worker.log", id);

    // ============================================
    // 2. CONEXIÓN A STORAGE
    // ============================================
    
    printf("\n📡 Conectando a Storage...\n");
    if (conectar_storage() != 0) {
        log_error(logger, "❌ Error al conectar con Storage");
        finalizar_worker();
        return EXIT_FAILURE;
    }

    printf("🤝 Handshake con Storage...\n");
    if (handshake_storage_pedir_blocksize() != 0) {
        log_error(logger, "❌ Error en handshake con Storage");
        finalizar_worker();
        return EXIT_FAILURE;
    }
    printf("✅ Storage conectado (BLOCK_SIZE=%u)\n", WORKER_BLOCK_SIZE);

    // ============================================
    // 3. INICIALIZACIÓN DE MEMORIA
    // ============================================
    
    printf("\n💾 Inicializando memoria interna...\n");
    iniciar_memoria();
    printf("✅ Memoria inicializada\n");

    // ============================================
    // 4. CONEXIÓN A MASTER
    // ============================================
    
    printf("\n📡 Conectando a Master...\n");
    if (conectar_master() != 0) {
        log_error(logger, "❌ Error al conectar con Master");
        finalizar_worker();
        return EXIT_FAILURE;
    }

    printf("🤝 Handshake con Master...\n");
    if (handshake_master_enviar_id() != 0) {
        log_error(logger, "❌ Error en handshake con Master");
        finalizar_worker();
        return EXIT_FAILURE;
    }
    printf("✅ Master conectado\n");

    // ============================================
    // 5. CREAR HILO DE ESCUCHA DEL MASTER
    // ============================================
    
    printf("\n🎧 Creando hilo de escucha del Master...\n");
    
    pthread_t thread_master;
    if (pthread_create(&thread_master, NULL, thread_escuchar_master, NULL) != 0) {
        log_error(logger, "❌ Error al crear hilo de escucha");
        finalizar_worker();
        return EXIT_FAILURE;
    }

    printf("✅ Hilo de escucha creado\n");
    printf("\n═══════════════════════════════════════════════\n");
    printf("✅ WORKER %s LISTO PARA RECIBIR QUERIES\n", id);
    printf("═══════════════════════════════════════════════\n");

    log_info(logger, "✅ Worker %s operativo - Esperando queries del Master", id);

    // ============================================
    // 6. ESPERAR FINALIZACIÓN DEL HILO DE ESCUCHA
    // ============================================
    
    // El hilo principal espera aquí hasta que el hilo de escucha finalice
    // (lo cual ocurre si se pierde la conexión con el Master)
    pthread_join(thread_master, NULL);

    // ============================================
    // 7. CLEANUP
    // ============================================
    
    printf("\n🛑 Finalizando worker...\n");
    log_info(logger, "Finalizando worker %s", id);
    finalizar_worker();
    
    printf("✅ Worker finalizado correctamente\n");
    return EXIT_SUCCESS;
}