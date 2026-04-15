// IO - tiago e ilo

#include "../../utils/src/utils/hello.h"

void handshake(int conexion) {
    t_paquete *paquete = crear_paquete();
	paquete->codigo_operacion = HANDSHAKE_IO;
    enviar_paquete(paquete, conexion);
    eliminar_paquete(paquete);
}

typedef enum {
    STDIN,
    STDOUT,
    SLEEP
} tipo_io;

tipo_io obtener_tipo_io(char* tipo_string) {
    if (strcmp(tipo_string, "STDIN") == 0) {
        return STDIN;
    } 
    else if (strcmp(tipo_string, "STDOUT") == 0) {
        return STDOUT;
    } 
    else if (strcmp(tipo_string, "SLEEP") == 0) {
        return SLEEP;
    } 
    else {
        printf("No recibi un tipo de IO \n");;
        return -1; 
    }
}

int main(int argc, char* argv[]) {
    
	t_config* config;
    char *archivo_config = argv[1];
    tipo_io tipo = obtener_tipo_io(argv[2]);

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

	logger = iniciar_logger("io.log", "IO", log_level);

    log_debug(logger, "Tipo de IO: %d", tipo);

	int conexion_kernel_scheduler = conectarConModulo("IP_KERNEL_SCHEDULER", "PUERTO_KERNEL_SCHEDULER", config);
    log_info(logger, "## Conectado a Kernel Scheduler");

    handshake(conexion_kernel_scheduler);

    liberar_conexion(conexion_kernel_scheduler);
    log_destroy(logger);
    config_destroy(config);

    return 0;
}