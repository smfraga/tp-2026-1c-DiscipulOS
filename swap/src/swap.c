// SWAP - golsho y shirly

#include "../../utils/src/utils/hello.h"

void handshake(int tamanio_bloque, int tamanio_total, int conexion) {
    t_paquete *paquete = crear_paquete();
	agregar_a_paquete(paquete, HANDSHAKE_SWAP, sizeof(int));
    agregar_a_paquete(paquete, tamanio_bloque, sizeof(int));
    agregar_a_paquete(paquete, tamanio_total, sizeof(int));
    enviar_paquete(paquete, conexion);
    eliminar_paquete(paquete);
}

int main(int argc, char* argv[]) {
    
	t_config* config;
    char *archivo_config = argv[1];

	config = iniciar_config(archivo_config);
	if (config == NULL)
	{
		printf("No se pudo encontrar el config \n");
		abort();
	}

	char* nivel_str = config_get_string_value(config, "LOG_LEVEL");
    if (nivel_str == NULL) {
        printf("ERROR: No se encontro LOG_LEVEL en el archivo config.\n");
        abort();
    }
    t_log_level log_level = log_level_from_string(nivel_str);

    int tamanio_bloque = config_get_int_value(config, "BLOCK_SIZE");
    int tamanio_total = config_get_int_value(config, "SWAP_FILE_SIZE");

	logger = iniciar_logger("swap.log", "SWAP", log_level);

	int conexion_kernel_memory = conectarConModulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config);
    log_info(logger, "## Conectado a Kernel Memory");

    handshake(tamanio_bloque, tamanio_total, conexion_kernel_memory);

    liberar_conexion(conexion_kernel_memory);
    log_destroy(logger);
    config_destroy(config);

    return 0;
}