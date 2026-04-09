// KERNEL MEMORY - golsho y shirly

#include "../../utils/src/utils/hello.h"

int main(int argc, char* argv[]) {

    t_config* config;
    char* puerto;

	logger = log_create("log.log", "Servidor", 1, LOG_LEVEL_DEBUG);

    config = iniciar_config("src/kernel_memory.config");
	if(config == NULL){
		printf("No se pudo crear el config");
		abort();
	}

    puerto = config_get_string_value(config,"PUERTO_KERNEL_MEMORY");	

	if(puerto == NULL) {
        log_error(logger, "ERROR: Falta PUERTO_KERNEL_MEMORY en kernel_memory.config.");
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