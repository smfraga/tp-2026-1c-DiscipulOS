// KERNEL MEMORY - golsho y shirly

#include "../../utils/src/utils/hello.h"

t_list *lista_sockets;

void *atenderCpu(void* arg)
{
	int socket_cliente = (int)(intptr_t)arg;
	
	t_list* datos_cpu  = recibir_paquete(socket_cliente);

	int* puntero_id = list_get(datos_cpu, 0);
	int id = *puntero_id;
	
	log_info(logger, "## CPU %d Conectada", id);

	recibirOperaciones(socket_cliente, CPU);
	log_debug(logger, "CPU %d desconectada", id);
	return NULL;	
}
void *atenderMemoryStick(void* arg)
{
	int socket_cliente = (int)(intptr_t)arg;

	t_list* datos_memory_stick = recibir_paquete(socket_cliente);

	int* puntero_tamanio = list_get(datos_memory_stick, 0);
	int tamanio = *puntero_tamanio;

	log_info(logger, "## Memory Stick de %d bytes Conectada", tamanio);

	recibirOperaciones(socket_cliente, MEMORY_STICK);
	return NULL;
}
void *atenderSwap(void* arg)
{
	int socket_cliente = (int)(intptr_t)arg;

	t_list* datos_swap = recibir_paquete(socket_cliente);

	int* puntero_tamanio_bloque = list_get(datos_swap, 0);
    int tamanio_bloque = *puntero_tamanio_bloque;
	log_debug(logger, "Tamanio bloque del swap: %d", tamanio_bloque);

	int* puntero_tamanio_total = list_get(datos_swap, 1);
    int tamanio_total = *puntero_tamanio_total;
	log_debug(logger, "Tamanio total del swap: %d", tamanio_total);

	recibirOperaciones(socket_cliente, SWAP);
	return NULL;
}
void *atenderKernelScheduler(void* arg)
{
	int socket_cliente = (int)(intptr_t)arg;

	t_list* datos_kernel_scheduler = recibir_paquete(socket_cliente);

	int* puntero_pid0 = list_get(datos_kernel_scheduler, 0);
    int pid0 = *puntero_pid0;
	log_debug(logger, "recibi el pid0: %d", pid0);

	recibirOperaciones(socket_cliente, KERNEL_SCHEDULER);
	return NULL;
}

void esperarConexiones(int server_fd)
{
	while (true)
	{

		int socket_cliente = accept(server_fd, NULL, NULL);

		list_add(lista_sockets, (void *)(intptr_t)socket_cliente);

		int cod_op = recibir_operacion(socket_cliente);

		pthread_t hilo;

		switch (cod_op)
		{
		case HANDSHAKE_CPU:
			pthread_create(&hilo, NULL, atenderCpu, (void *)(intptr_t)socket_cliente);
			pthread_detach(hilo);
			break;
		case HANDSHAKE_MEMORY_STICK:
			pthread_create(&hilo, NULL, atenderMemoryStick, (void *)(intptr_t)socket_cliente);
			pthread_detach(hilo);
			break;
		case HANDSHAKE_SWAP:
			pthread_create(&hilo, NULL, atenderSwap, (void *)(intptr_t)socket_cliente);
			pthread_detach(hilo);
			break;
		case HANDSHAKE_KERNEL_SCHEDULER:
			log_info(logger, "## Kernel Scheduler Conectado - FD del socket: %d", socket_cliente);
			pthread_create(&hilo, NULL, atenderKernelScheduler, (void *)(intptr_t)socket_cliente);
			pthread_detach(hilo);
			break;
		default:
			log_error(logger, "No recibi un handshake");
			return;
		}
	}
}

int main(int argc, char *argv[])
{
	t_config *config;
	char *puerto;
	char *archivo_config = argv[1];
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

	logger = iniciar_logger("kernel_memory.log", "KERNEL_MEMORY", log_level);

	puerto = config_get_string_value(config, "PUERTO_KERNEL_MEMORY");
	if (puerto == NULL)
	{
		log_error(logger, "Falta PUERTO_KERNEL_MEMORY");
		abort();
	}

	int server_fd = iniciar_servidor(puerto);
	
	esperarConexiones(server_fd);

	return 0;
}