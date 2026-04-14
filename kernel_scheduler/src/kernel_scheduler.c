// KERNEL SCHEDULER - tiago e ilo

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

		pthread_t hilo;

		switch (cod_op)
		{
		case HANDSHAKE_CPU:
			pthread_create(&hilo, NULL, atenderCpu, (void *)(intptr_t)socket_cliente);
            pthread_detach(hilo);
			break;
		case HANDSHAKE_IO:
			pthread_create(&hilo, NULL, atenderIo, (void *)(intptr_t)socket_cliente);
            pthread_detach(hilo);
			break;
		default:
			log_error(logger, "No es un modulo valido");
			return;
		}
	}
}

void handshake(int pid0, int conexion) {
	t_paquete *paquete = crear_paquete();
	agregar_a_paquete(paquete, HANDSHAKE_KERNEL_SCHEDULER, sizeof(int));
	agregar_a_paquete(paquete, pid0, sizeof(int));
    enviar_paquete(paquete, conexion);
    eliminar_paquete(paquete);
}

int main(int argc, char *argv[])
{
	t_config *config;
	char *puerto;
	char *archivo_config = argv[1];
	lista_sockets = list_create();
	int pid0 = atoi(argv[2]);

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

    int conexion_kernel_memory = conectarConModulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config); // CONEXION COMO CLIENTE
	log_info(logger, "## Conectado a Kernel Memory");


	handshake(pid0, conexion_kernel_memory);

    liberar_conexion(conexion_kernel_memory);

	esperarConexiones(server_fd);
    log_destroy(logger);
    config_destroy(config);

	return 0;
}
