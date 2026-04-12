// KERNEL MEMORY - golsho y shirly

#include "../../utils/src/utils/hello.c"

t_list *lista_sockets;

void *atenderCpu(void* arg)
{
	int socket_cliente = (int)(intptr_t)arg;
	recibirOperaciones(socket_cliente);
}
void *atenderMemoryStick(void* arg)
{
	int socket_cliente = (int)(intptr_t)arg;
	recibirOperaciones(socket_cliente);
}
void *atenderSwap(void* arg)
{
	int socket_cliente = (int)(intptr_t)arg;
	recibirOperaciones(socket_cliente);
}
void *atenderKernelScheduler(void* arg)
{
	int socket_cliente = (int)(intptr_t)arg;
	recibirOperaciones(socket_cliente);
}

void esperarConexiones(server_fd)
{
	log_info(logger, "esperar conexiones");
	while (true)
	{
		log_info(logger, "server_fd: %d", server_fd);
		int socket_cliente = accept(server_fd, NULL, NULL);
		log_info(logger, "socket cliente: %d", socket_cliente);
		list_add(lista_sockets, (void *)(intptr_t)socket_cliente); // agregamos el nuevo socket a la lista

		// ahora creamos un hilo para ese socket

		int cod_op = recibir_operacion(socket_cliente);
		log_info(logger, "cod op: %d", cod_op);

		if (cod_op != MENSAJE)
		{
			log_info(logger, "RECIBIMOS ALGO DIFERENTE A UN MENSAJE");
			break;
		}

		char *mensaje = recibir_mensaje(socket_cliente);
		log_info(logger, "*mensaje: %s", mensaje);
		int codigo = atoi(mensaje);
		log_info(logger, "codigo: %d", codigo);

		pthread_t hilo;
		char *mensaje_hilo = "Hilo de ";
		log_info(logger, "mensaje hilo: %s", mensaje_hilo);
		switch (codigo)
		{
		case CPU:
			pthread_create(&hilo, NULL, atenderCpu(socket_cliente), (void *)mensaje_hilo);
			break;
		case MEMORY_STICK:
			pthread_create(&hilo, NULL, atenderMemoryStick(socket_cliente), (void *)mensaje_hilo);
			break;
		case SWAP:

			pthread_create(&hilo, NULL, atenderSwap(socket_cliente), (void *)mensaje_hilo);
			break;
		case KERNEL_SCHEDULER:
			pthread_create(&hilo, NULL, atenderKernelScheduler(socket_cliente), (void *)mensaje_hilo);
			break;
		default:
			log_error(logger, "NO es un modulo valido");
			break;
		}
	}
}

int main(int argc, char *argv[])
{
	t_config *config;
	char *puerto;
	char *archivo_config = argv[1];
	modulo_code id = KERNEL_MEMORY;
	config = iniciar_config(archivo_config);
	lista_sockets = list_create();

	if (config == NULL)
	{
		printf("No se pudo encontrar el config \n");
		abort();
	}

	t_log_level log_level = log_level_from_string(config_get_string_value(config, "LOG_LEVEL"));

	logger = iniciar_logger("KERNEL_MEMORY", log_level);

	puerto = config_get_string_value(config, "PUERTO_KERNEL_MEMORY");

	log_info(logger, "Puerto leído del config: %s", puerto);
	if (puerto == NULL)
	{
		log_error(logger, "ERROR: Falta PUERTO_KERNEL_MEMORY");
		abort();
	}

	int server_fd = iniciar_servidor(puerto);
	log_info(logger, "Servidor listo para recibir al cliente");
	

	log_info(logger, "estoy mandando el sotkcet server: %d", server_fd);
	esperarConexiones(server_fd);

	return EXIT_SUCCESS;
}