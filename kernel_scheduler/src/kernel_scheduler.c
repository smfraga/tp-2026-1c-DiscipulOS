// KERNEL SCHEDULER - tiago e ilo

#include "kernel_scheduler.h"

int main(int argc, char *argv[])
{

	error_argumentos(argc, 2);

	t_config *config;
	char *puerto;
	char *archivo_config = argv[1];
	lista_conexiones = list_create();
	char *path_incial = argv[2];
	index_pid = 1;
	config = procesar_config(archivo_config);
	t_log_level log_level = procesar_log_level(config);

	logger = iniciar_logger("kernel_scheduler.log", "KERNEL_SCHEDULER", log_level);

	puerto = procesar_puerto(config);

	int server_fd = iniciar_servidor(puerto);

	int conexion_kernel_memory = conectar_con_modulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config); // CONEXION COMO CLIENTE
	log_info(logger, "## Conectado a Kernel Memory");

	handshake(path_incial, conexion_kernel_memory);

	liberar_conexion(conexion_kernel_memory);

	esperar_conexiones(server_fd);
	log_destroy(logger);
	config_destroy(config);

	return 0;
}

void *atender_cpu(void *conexion)
{
	int conexion_cpu = *(int *)conexion;

	t_list *datos_cpu = recibir_paquete(conexion_cpu);

	int *puntero_id = list_get(datos_cpu, 0);
	int id = *puntero_id;

	log_info(logger, "## CPU %d Conectada", id);

	recibir_operaciones_cpu(conexion_cpu, id);

	list_destroy_and_destroy_elements(datos_cpu, free);
}

void *atender_io(void *conexion)
{
	int conexion_io = *(int *)conexion;
}

void esperar_conexiones(int server_fd)
{
	while (true)
	{

		int conexion = accept(server_fd, NULL, NULL);

		//	list_add(lista_conexiones, *(int*) conexion);

		int cod_op = recibir_operacion(conexion);

		pthread_t hilo;

		switch (cod_op)
		{
		case HANDSHAKE_CPU:
			pthread_create(&hilo, NULL, atender_cpu, &conexion);
			pthread_detach(hilo);
			break;
		case HANDSHAKE_IO:
			pthread_create(&hilo, NULL, atender_io, &conexion);
			pthread_detach(hilo);
			break;
		default:
			log_error(logger, "No recibi un handshake");
			return;
		}
	}
}

void handshake(int pid0, int conexion)
{
	t_paquete *paquete = crear_paquete(HANDSHAKE_KERNEL_SCHEDULER);
	agregar_a_paquete(paquete, &pid0, sizeof(int));
	enviar_paquete(paquete, conexion);
	eliminar_paquete(paquete);
}

t_proceso* crear_proceso(nombre_archivo, prioridad)
{
	t_proceso* proceso;
	proceso->pid = index_pid;
	proceso->path = nombre_archivo;
	proceso->prioridad;
	proceso->estado = NEW;

	index_pid++;

	return proceso;
}

void recibir_operaciones_cpu(int conexion, int id_cpu)
{
	while (1)
	{
		int cod_op = recibir_operacion(conexion);

		switch (cod_op)
		{
		case CREAR_PROCESO:
			t_list *paquete = recibir_paquete(conexion);

			char *nombre_archivo = (char *)list_get(paquete, 0);
			int prioridad = *(int *)list_get(paquete, 1);

			t_proceso* proceso = crear_proceso(nombre_archivo, prioridad);

			break;
		case -1:
			log_error(logger, "CPU %d desconectado", id_cpu);
			return;
		default:
			break;
		}
	}
}
