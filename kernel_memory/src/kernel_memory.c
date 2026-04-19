// KERNEL MEMORY - golsho y shirly

#include "../../utils/src/utils/hello.h"

t_list *lista_sockets;
t_list *lista_procesos;

typedef struct
{
	int pid;
	t_contexto_ejecucion contexto;
	t_list *instrucciones;
} t_pcb;

typedef struct
{
	t_list *segmentos;
	t_list *registros;
} t_contexto_ejecucion;

t_pcb *buscar_proceso(int pid)
{

	for (int i = 0; i < list_size(lista_procesos); i++)
	{
		t_pcb *proceso = list_get(lista_procesos, i);
		if (proceso->pid == pid)
		{
			return proceso;
		}
	}
	return NULL;
}

void recibir_operaciones_cpu(int conexion)
{
	while (1)
	{
		int cod_op = recibir_operacion(conexion);
		switch (cod_op)
		{
		case SOLICITUD_CONTEXTO_EJECUCION:
			t_list *paquete = recibir_paquete(conexion);

			int *puntero_pid = list_get(paquete, 0);
			list_destroy_and_destroy_elements(paquete, free);
			int pid = *puntero_pid;

			t_pcb *proceso = buscar_proceso(pid);
			if (proceso == NULL)
			{
				log_error(logger, "PID %d no encontrado", pid);
				break;
			}
			t_contexto_ejecucion contexto = proceso->contexto;
			t_paquete *nuevo_paquete = crear_paquete(RESPUESTA_CONTEXTO_EJECUCION);

			agregar_a_paquete(nuevo_paquete, &contexto, sizeof(contexto));
			enviar_paquete(nuevo_paquete, conexion);
			eliminar_paquete(nuevo_paquete);
			break;
		case -1:
			log_error(logger, "CPU desconectada");
			return;
		default:
			break;
		}
	}
}

void recibir_operaciones_ks(int conexion)
{
	while (1)
	{
		int cod_op = recibir_operacion(conexion);
		switch (cod_op)
		{
		case CREAR_PROCESO:
			t_list *paquete = recibir_paquete(conexion);

			int *puntero_pid = list_get(paquete, 0);
			char *archivo = list_get(paquete, 1);

			list_destroy_and_destroy_elements(paquete, free);

			int pid = *puntero_pid;
			break;
		case -1:
			log_error(logger, "KERNEL SCHEDULER desconectado");
			return;
		default:
			break;
		}
	}
}

void *atenderCpu(void *arg)
{
	int conexion = (int)(intptr_t)arg;

	t_list *datos_cpu = recibir_paquete(conexion);

	int *puntero_id = list_get(datos_cpu, 0);
	int id = *puntero_id;

	log_info(logger, "## CPU %d Conectada", id);

	recibir_operaciones_cpu(conexion);

	list_destroy_and_destroy_elements(datos_cpu, free);
}
void *atenderMemoryStick(void *arg)
{
	int conexion = (int)(intptr_t)arg;

	t_list *datos_memory_stick = recibir_paquete(conexion);

	int *puntero_tamanio = list_get(datos_memory_stick, 0);
	int tamanio = *puntero_tamanio;

	log_info(logger, "## Memory Stick de %d bytes Conectada", tamanio);

	list_destroy_and_destroy_elements(datos_memory_stick, free);
}
void *atenderSwap(void *arg)
{
	int conexion = (int)(intptr_t)arg;

	t_list *datos_swap = recibir_paquete(conexion);

	int *puntero_tamanio_bloque = list_get(datos_swap, 0);
	int tamanio_bloque = *puntero_tamanio_bloque;
	log_debug(logger, "Tamanio bloque del swap: %d", tamanio_bloque);

	int *puntero_tamanio_total = list_get(datos_swap, 1);
	int tamanio_total = *puntero_tamanio_total;
	log_debug(logger, "Tamanio total del swap: %d", tamanio_total);

	list_destroy_and_destroy_elements(datos_swap, free);
}
void *atenderKernelScheduler(void *arg)
{
	int conexion = (int)(intptr_t)arg;

	t_list *datos_kernel_scheduler = recibir_paquete(conexion);

	int *puntero_pid0 = list_get(datos_kernel_scheduler, 0);
	int pid0 = *puntero_pid0;
	log_debug(logger, "Recibi el pid0: %d", pid0);

	recibir_operaciones_ks(conexion);

	list_destroy_and_destroy_elements(datos_kernel_scheduler, free);
}

void esperarConexiones(int server_fd)
{
	while (true)
	{

		int conexion = accept(server_fd, NULL, NULL);

		list_add(lista_sockets, (void *)(intptr_t)conexion);

		int cod_op = recibir_operacion(conexion);

		pthread_t hilo;

		switch (cod_op)
		{
		case HANDSHAKE_CPU:
			pthread_create(&hilo, NULL, atenderCpu, (void *)(intptr_t)conexion);
			pthread_detach(hilo);
			break;
		case HANDSHAKE_MEMORY_STICK:
			pthread_create(&hilo, NULL, atenderMemoryStick, (void *)(intptr_t)conexion);
			pthread_detach(hilo);
			break;
		case HANDSHAKE_SWAP:
			pthread_create(&hilo, NULL, atenderSwap, (void *)(intptr_t)conexion);
			pthread_detach(hilo);
			break;
		case HANDSHAKE_KERNEL_SCHEDULER:
			log_info(logger, "## Kernel Scheduler Conectado - FD del socket: %d", conexion);
			pthread_create(&hilo, NULL, atenderKernelScheduler, (void *)(intptr_t)conexion);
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

	error_argumentos(argc, 1);

	t_config *config;
	char *puerto;
	char *archivo_config = argv[1];
	lista_sockets = list_create();

	config = procesar_config(archivo_config);
	t_log_level log_level = procesar_log_level(config);

	logger = iniciar_logger("kernel_memory.log", "KERNEL_MEMORY", log_level);

	puerto = procesar_puerto(config);

	int server_fd = iniciar_servidor(puerto);

	esperarConexiones(server_fd);

	// guardar contextos

	return 0;
}