// KERNEL SCHEDULER - tiago e ilo

#include "../../utils/src/utils/hello.h"

t_list *lista_sockets;

void *atender_cpu(void* arg)
{
	int socket_cliente = (int)(intptr_t)arg;
	
	t_list* datos_cpu  = recibir_paquete(socket_cliente);

	int* puntero_id = list_get(datos_cpu, 0);
	int id = *puntero_id;
	
	log_info(logger, "## CPU %d Conectada", id);

	list_destroy_and_destroy_elements(datos_cpu, free);	
}
void *atender_io(void* arg)
{
	int socket_cliente = (int)(intptr_t)arg;
}

void esperar_conexiones(int server_fd)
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
			pthread_create(&hilo, NULL, atender_cpu, (void *)(intptr_t)socket_cliente);
            pthread_detach(hilo);
			break;
		case HANDSHAKE_IO:
			pthread_create(&hilo, NULL, atender_io, (void *)(intptr_t)socket_cliente);
            pthread_detach(hilo);
			break;
		default:
			log_error(logger, "No recibi un handshake");
			return;
		}
	}
}

void handshake(int pid0, int conexion) {
	t_paquete *paquete = crear_paquete(HANDSHAKE_KERNEL_SCHEDULER);
	agregar_a_paquete(paquete, &pid0, sizeof(int));
    enviar_paquete(paquete, conexion);
    eliminar_paquete(paquete);
}

int main(int argc, char *argv[]) {

	error_argumentos(argc, 2);

	t_config *config;
	char *puerto;
	char *archivo_config = argv[1];
	lista_sockets = list_create();
	int pid0 = atoi(argv[2]);

	config = procesar_config(archivo_config);
	t_log_level log_level = procesar_log_level(config);

	logger = iniciar_logger("kernel_scheduler.log", "KERNEL_SCHEDULER", log_level);

	puerto = procesar_puerto(config);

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
