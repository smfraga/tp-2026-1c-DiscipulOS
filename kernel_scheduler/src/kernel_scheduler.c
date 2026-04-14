// KERNEL SCHEDULER - tiago e ilo

#include "../../utils/src/utils/hello.h"

t_list *lista_sockets;

void *atenderCpu(void* arg)
{
	int socket_cliente = (int)(intptr_t)arg;
	
	// int cod_op = recibir_operacion(socket_cliente); <-- warning a corregir
	char* id_string = recibir_mensaje(socket_cliente);
	int id = atoi(id_string);
	log_info(logger, "## CPU %d Conectada", id);
	recibirOperaciones(socket_cliente, CPU);
	log_debug(logger, "CPU %d desconectada", id);
	return NULL;
}
void *atenderIo(void* arg)
{
	int socket_cliente = (int)(intptr_t)arg;
	recibirOperaciones(socket_cliente, IO);
	return NULL;
}

void esperarConexiones(int server_fd)
{
	while (true)
	{

		int socket_cliente = accept(server_fd, NULL, NULL);

		list_add(lista_sockets, (void *)(intptr_t)socket_cliente);

		int cod_op = recibir_operacion(socket_cliente);

		if (cod_op != MENSAJE)
		{
			log_error(logger, "Recibimos algo diferente a un mensaje");
			break;
		}

		char *mensaje = recibir_mensaje(socket_cliente);
		int codigo = atoi(mensaje);
		free(mensaje);

		pthread_t hilo;

		switch (codigo)
		{
		case CPU:
			pthread_create(&hilo, NULL, atenderCpu, (void *)(intptr_t)socket_cliente);
            pthread_detach(hilo);
			break;
		case IO:
			pthread_create(&hilo, NULL, atenderIo, (void *)(intptr_t)socket_cliente);
            pthread_detach(hilo);
			break;
		default:
			log_error(logger, "No es un modulo valido");
			return;
		}
	}
}

int main(int argc, char *argv[])
{
	t_config *config;
	char *puerto;
	char *archivo_config = argv[1];
	modulo_code modulo = KERNEL_SCHEDULER;
	lista_sockets = list_create();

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

	logger = iniciar_logger("kernel_scheduler.log", "KERNEL_SCHEDULER", log_level);

	puerto = config_get_string_value(config, "PUERTO_KERNEL_SCHEDULER");
	if (puerto == NULL)
	{
		log_error(logger, "Falta PUERTO_KERNEL_SCHEDULER");
		abort();
	}

	int server_fd = iniciar_servidor(puerto);

    int conexion_kernel_memory = conectarConModulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config, modulo); // CONEXION COMO CLIENTE
	log_info(logger, "## Conectado a Kernel Memory");

    liberar_conexion(conexion_kernel_memory);

	esperarConexiones(server_fd);
    log_destroy(logger);
    config_destroy(config);

	return 0;
}
