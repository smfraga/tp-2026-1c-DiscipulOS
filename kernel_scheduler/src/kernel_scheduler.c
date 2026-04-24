// KERNEL SCHEDULER - tiago e ilo

#include "kernel_scheduler.h"

t_list *lista_conexiones_cpu;
t_list *lista_conexiones_io;
t_queue *estado_new;
int index_pid;
pthread_mutex_t mutex_estado_new;
sem_t sem_hay_en_estado_new;

int main(int argc, char *argv[])
{

	error_argumentos(argc, 2);

	t_config *config;
	char *puerto;
	char *archivo_config = argv[1];
	lista_conexiones_cpu = list_create();
	lista_conexiones_io = list_create();
	char *path_incial = argv[2];
	index_pid = 1; // contador para el id de procesos.
	config = procesar_config(archivo_config);
	t_log_level log_level = procesar_log_level(config);
	estado_new = queue_create();
	pthread_mutex_init(&mutex_estado_new, NULL);
	sem_init(&sem_hay_en_estado_new, 0, 0);

	logger = iniciar_logger("kernel_scheduler.log", "KERNEL_SCHEDULER", log_level);

	puerto = procesar_puerto(config);

	int server_fd = iniciar_servidor(puerto);

	int conexion_kernel_memory = conectar_con_modulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config); // CONEXION COMO CLIENTE
	log_info(logger, "## Conectado a Kernel Memory");

	handshake(path_incial, conexion_kernel_memory);

	liberar_conexion(conexion_kernel_memory);

	// 2 hilos de planificadores

	esperar_conexiones(server_fd);

	queue_destroy_and_destroy_elements(estado_new, free);
	sem_destroy(&sem_hay_en_estado_new);
	pthread_mutex_destroy(&mutex_estado_new);
	list_destroy_and_destroy_elements(lista_conexiones_cpu, free);
	list_destroy_and_destroy_elements(lista_conexiones_io, free);
	log_destroy(logger);
	config_destroy(config);

	return 0;
}

void *atender_cpu(void *conexion)
{
	int conex_cpu = *(int *)conexion;

	t_list *datos_cpu = recibir_paquete(conex_cpu);

	int *puntero_id = list_get(datos_cpu, 0);
	int id = *puntero_id;

	conexion_cpu *cpu = malloc(sizeof(conexion_cpu));
	cpu->conexion = conex_cpu;
	cpu->id = id;

	log_info(logger, "## CPU %d Conectada", id);

	list_add(lista_conexiones_cpu, cpu);

	recibir_operaciones_cpu(conex_cpu, id);

	list_destroy_and_destroy_elements(datos_cpu, free);
}

void *atender_io(void *conexion)
{
	int conexion_io = *(int *)conexion;

	list_add(lista_conexiones_io, &conexion_io); // ver q poner dsp
}

void esperar_conexiones(int server_fd)
{
	while (true)
	{

		int *conexion = malloc(sizeof(int));
		*conexion = accept(server_fd, NULL, NULL);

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

void crear_proceso(char *nombre_archivo, int prioridad)
{
	t_proceso *proceso = malloc(sizeof(t_proceso));

	proceso->pid = index_pid;
	proceso->path = string_duplicate(nombre_archivo);
	proceso->prioridad = prioridad;
	proceso->estado = NEW;

	pthread_mutex_lock(&mutex_estado_new);

	index_pid++;
	
	queue_push(estado_new, proceso);

	pthread_mutex_unlock(&mutex_estado_new);

	sem_post(&sem_hay_en_estado_new);
}

void recibir_operaciones_cpu(int conexion, int id_cpu)
{
	while (1)
	{
		int cod_op = recibir_operacion(conexion);
		t_list *paquete;
		char *nombre_archivo;
		int prioridad;
		t_proceso *proceso;
		switch (cod_op)
		{
		case CREAR_PROCESO:
			paquete = recibir_paquete(conexion);

			nombre_archivo = (char *)list_get(paquete, 0);
			prioridad = *(int *)list_get(paquete, 1);

			crear_proceso(nombre_archivo, prioridad);

			list_destroy_and_destroy_elements(paquete, free);
			break;
		case -1:
			log_error(logger, "CPU %d desconectado", id_cpu);
			return;
		default:
			break;
		}
	}
}
