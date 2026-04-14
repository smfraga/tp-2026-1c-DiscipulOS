// CPU - fragui

#include "../../utils/src/utils/hello.h"

int main(int argc, char* argv[]) {

	t_config* config;

	modulo_code modulo = CPU;
	char *archivo_config = argv[1];
	char *id = argv[2];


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

	int conexion_kernel_memory = conectarConModulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config, modulo);
	int conexion_kernel_scheduler = conectarConModulo("IP_KERNEL_SCHEDULER", "PUERTO_KERNEL_SCHEDULER", config, modulo);
	int conexion_memory_stick = conectarConModulo("IP_MEMORY_STICK", "PUERTO_MEMORY_STICK", config, modulo);
	log_info(logger, "CPU %s conectada y esperando", id);
	enviar_mensaje(id, conexion_kernel_memory);
	enviar_mensaje(id, conexion_kernel_scheduler);
	enviar_mensaje(id, conexion_memory_stick);

	liberar_conexion(conexion_kernel_memory);
    liberar_conexion(conexion_kernel_scheduler);
    liberar_conexion(conexion_memory_stick);
    log_destroy(logger);
    config_destroy(config);

    return 0;
}