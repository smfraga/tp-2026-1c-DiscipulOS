// MEMORY STICK - fragui

#include "../../utils/src/utils/hello.c"


int main(int argc, char* argv[]) {

    t_config* config;
    char* puerto;

    logger = log_create("log.log", "Memory Stick", 1, LOG_LEVEL_DEBUG);
    
    config = iniciar_config("src/memory_stick.config");
    
    if(config == NULL){
        printf("4. Entré al IF del config NULL\n");
        log_error(logger, "No se pudo encontrar el config");
        abort();
    }
    
    puerto = config_get_string_value(config, "PUERTO_MEMORY_STICK");	
	printf("puerto: " , puerto);
	if(puerto == NULL) {
        log_error(logger, "ERROR: Falta PUERTO_MEMORY_STICK en memory_stick.config.");
        abort();
    }

	int server_fd = iniciar_servidor(puerto);
	log_info(logger, "Servidor listo para recibir al cliente");
	int cliente_fd = esperar_cliente(server_fd);

	t_list* lista;
	while (1) {
		int cod_op = recibir_operacion(cliente_fd);
		switch (cod_op) {
		case MENSAJE:
			recibir_mensaje(cliente_fd);
			break;
		case PAQUETE:
			lista = recibir_paquete(cliente_fd);
			log_info(logger, "Me llegaron los siguientes valores:\n");
			list_iterate(lista, (void*) iterator);
			break;
		case -1:
			log_error(logger, "el cliente se desconecto. Terminando servidor");
			return EXIT_FAILURE;
		default:
			log_warning(logger,"Operacion desconocida. No quieras meter la pata");
			break;
		}
	}
	return EXIT_SUCCESS;
}
