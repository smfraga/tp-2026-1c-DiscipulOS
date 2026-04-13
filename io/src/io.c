// IO - tiago e ilo

#include "../../utils/src/utils/hello.h"

int main(int argc, char* argv[]) {
    
    int conexion;
	modulo_code modulo = IO;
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

	logger = iniciar_logger("IO", log_level);

	int conexion_kernel_scheduler = conectarConModulo("IP_KERNEL_SCHEDULER", "PUERTO_KERNEL_SCHEDULER", config, modulo);
    log_info(logger, "## Conectado a Kernel Scheduler");

    liberar_conexion(conexion_kernel_scheduler);
    log_destroy(logger);
    config_destroy(config);

    return 0;
}