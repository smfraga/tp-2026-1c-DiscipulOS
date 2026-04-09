// KERNEL MEMORY - golsho y shirly

#include "../../utils/src/utils/hello.c"

int main(int argc, char* argv[]) {

    t_config* config;
    char* puerto;
	char* archivo_config = argv[1];
	
    config = iniciar_config(archivo_config);
    
    if(config == NULL){
        printf("No se pudo encontrar el config");
        abort();
    }

	t_log_level log_level = log_level_from_string(config_get_string_value(config, "LOG_LEVEL"));	

	logger = iniciar_logger("KERNEL_MEMORY", log_level);
    
    puerto = config_get_string_value(config, "PUERTO_KERNEL_MEMORY");	
	
	if(puerto == NULL) {
        log_error(logger, "ERROR: Falta PUERTO_KERNEL_MEMORY");
        abort();
    }

	int server_fd = iniciar_servidor(puerto);
	log_debug(logger, "Servidor listo para recibir al cliente");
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

			modulo_code* id_modulo = list_get(lista, 0);
			modulo_code modulo_conectado = *id_modulo;

			log_info(logger, ("## :", modulo_conectado));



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