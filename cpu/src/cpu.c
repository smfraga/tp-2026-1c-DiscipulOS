// CPU - fragui

#include "../../utils/src/utils/hello.c"

int main(int argc, char* argv[]) {
    
    int conexion;
	char* ip_kernel_memory;
	char* puerto_kernel_memory;
	modulo_code id = CPU;
	t_config* config;

	/* ---------------- ARCHIVOS DE CONFIGURACION ---------------- */

	config = iniciar_config("src/cpu.config");
	if(config == NULL){
		printf("No se pudo crear el config");
		abort();
	}

	t_log_level log_level = log_level_from_string(config_get_string_value(config, "LOG_LEVEL"));	

	logger = iniciar_logger("CPU", log_level);

	log_info(logger,"Soy un Log");

	ip_kernel_memory = config_get_string_value(config,"IP_KERNEL_MEMORY");	
	puerto_kernel_memory = config_get_string_value(config,"PUERTO_KERNEL_MEMORY");

	if(ip_kernel_memory == NULL || puerto_kernel_memory == NULL) {
        log_error(logger, "ERROR: Faltan la IP o el PUERTO en cpu.config. Revisa el archivo.");
        abort();
    }	

	log_info(logger,"IP_KERNEL_MEMORY: %s",ip_kernel_memory);
	log_info(logger,"PUERTO_KERNEL_MEMORY: %s",puerto_kernel_memory);
	
	/* ---------------- CONEXION FINAL ---------------- */

	leer_consola(logger);
    
	conexion = crear_conexion(ip_kernel_memory, puerto_kernel_memory);

	char id_string[10]; // Reservamos un lugarcito rápido para el número
    sprintf(id_string, "%d", id); // Armamos el texto
    
    enviar_mensaje(id_string, conexion); // Ahora sí, mandamos un texto real
	

	terminar_programa(conexion, logger, config);
}
