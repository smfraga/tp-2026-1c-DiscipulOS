// CPU - fragui

#include "../../utils/src/utils/hello.h"

void handshake(int id, int conexion) {
	t_paquete *paquete = crear_paquete();
	agregar_a_paquete(paquete, HANDSHAKE_CPU, sizeof(int));
    agregar_a_paquete(paquete, id, sizeof(int));
    enviar_paquete(paquete, conexion);
    eliminar_paquete(paquete);
}

int main(int argc, char* argv[]) {

	t_config* config;
	char *archivo_config = argv[1];
	int id = atoi(argv[2]);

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

	char *archivo_log = string_from_format("cpu%s.log", id);
	char *nombre_modulo = string_from_format("CPU%s", id);
	logger = iniciar_logger(archivo_log, nombre_modulo, log_level);
	free(archivo_log);
	free(nombre_modulo);

	int conexion_kernel_memory = conectarConModulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config);
	int conexion_kernel_scheduler = conectarConModulo("IP_KERNEL_SCHEDULER", "PUERTO_KERNEL_SCHEDULER", config);
	int conexion_memory_stick = conectarConModulo("IP_MEMORY_STICK", "PUERTO_MEMORY_STICK", config);
	log_debug(logger, "CPU %s conectada y esperando", id);

	handshake(id, conexion_kernel_memory);
	handshake(id, conexion_kernel_scheduler);
	handshake(id, conexion_memory_stick);

	liberar_conexion(conexion_kernel_memory);
    liberar_conexion(conexion_kernel_scheduler);
    liberar_conexion(conexion_memory_stick);
    log_destroy(logger);
    config_destroy(config);

    return 0;
}