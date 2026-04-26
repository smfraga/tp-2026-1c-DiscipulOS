// KERNEL SCHEDULER - tiago e ilo

#include "kernel_scheduler.h"

t_list *lista_conexiones_cpu;
t_list *lista_conexiones_io;
t_queue *estado_new;
int index_pid;
pthread_mutex_t mutex_estado_new;
sem_t sem_hay_en_estado_new;

t_list *estado_ready;
pthread_mutex_t mutex_estado_ready;
sem_t sem_ready;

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
	int conexion_kernel_memory;
	estado_ready = list_create();
	pthread_mutex_init(&mutex_estado_ready, NULL);
	sem_init(&sem_ready, 0, 0);
	pthread_t hilo_pcp;
	pthread_t hilo_plp;
	pthread_t hilo_memory;

	logger = iniciar_logger("kernel_scheduler.log", "KERNEL_SCHEDULER", log_level);

	puerto = procesar_puerto(config);

	int server_fd = iniciar_servidor(puerto);

	conexion_kernel_memory = conectar_con_modulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config); // CONEXION COMO CLIENTE
	log_info(logger, "## Conectado a Kernel Memory");

	handshake(path_incial, conexion_kernel_memory);

	// creo hilo para escuchar a la memory
	pthread_create(&hilo_memory, NULL, escuchar_kernel_memory, NULL);
	pthread_detach(hilo_memory);

	// 2 hilos de planificadores

	// largo plazo
	pthread_create(&hilo_plp, NULL, planificador_largo_plazo, NULL);
	pthread_detach(hilo_plp);

	// corto plazo

	pthread_t hilo_pcp;
	pthread_create(&hilo_pcp, NULL, planificador_corto_plazo, NULL);
	pthread_detach(hilo_pcp);

	esperar_conexiones(server_fd);

	// libero memoria

	liberar_conexion(conexion_kernel_memory);
	queue_destroy_and_destroy_elements(estado_new, destruir_proceso);
	sem_destroy(&sem_hay_en_estado_new);
	pthread_mutex_destroy(&mutex_estado_new);
	list_destroy_and_destroy_elements(lista_conexiones_cpu, free);
	list_destroy_and_destroy_elements(lista_conexiones_io, free);
	log_destroy(logger);
	config_destroy(config);

	return 0;
}

void *planificador_largo_plazo(void *arg)
{
	while (1)
	{
		// 1. Esperamos a que alguien haga sem_post desde crear_proceso
		sem_wait(&sem_hay_en_estado_new);

		// 2. Zona segura: sacamos el proceso de la cola NEW
		pthread_mutex_lock(&mutex_estado_new);
		t_proceso *proceso = queue_pop(estado_new);
		pthread_mutex_unlock(&mutex_estado_new);

		// 3. Le cambiamos el estado
		proceso->estado = READY;

		// 4. Zona segura: lo metemos en la lista READY
		pthread_mutex_lock(&mutex_estado_ready);
		list_add(estado_ready, proceso);
		pthread_mutex_unlock(&mutex_estado_ready);

		// 5. Log obligatorio exacto como pide el documento
		log_info(logger, "## (%d) Pasa del estado NEW al estado READY", proceso->pid);

		// 6. Le avisamos al Planificador de Corto Plazo que tiene trabajo
		sem_post(&sem_ready);
	}

	return NULL;
}

void *planificador_corto_plazo(void *arg)
{
	while (1)
	{
		// 1. El hilo duerme hasta que el de Largo Plazo haga sem_post(&sem_ready)
		sem_wait(&sem_ready);

		// 2. Zona segura: sacamos al primero de la lista READY (Índice 0 = FIFO)
		pthread_mutex_lock(&mutex_estado_ready);
		t_proceso *proceso_a_ejecutar = list_remove(estado_ready, 0);
		pthread_mutex_unlock(&mutex_estado_ready);

		// 3. Actualizamos el estado
		proceso_a_ejecutar->estado = EXEC;

		// 4. Log obligatorio de la cátedra
		log_info(logger, "## (%d) Pasa del estado READY al estado EXEC", proceso_a_ejecutar->pid);

		// --- ACÁ MÁS ADELANTE AGREGAREMOS LA COMUNICACIÓN CON CPU ---
		// Ejemplo:
		// enviar_contexto_a_cpu(proceso_a_ejecutar);
		// esperar_que_cpu_devuelva_el_contexto();
	}

	return NULL;
}

void *atender_cpu(void *conexion)
{
	int conex_cpu = *(int *)conexion;
	free(conexion);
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

	return NULL;
}

void *atender_io(void *conexion)
{
	int conexion_io = *(int *)conexion;

	list_add(lista_conexiones_io, &conexion_io); // ver q poner dsp

	return NULL;
}

void esperar_conexiones(int server_fd)
{
	while (true)
	{

		int *conexion = malloc(sizeof(int));
		*conexion = accept(server_fd, NULL, NULL);

		int cod_op = recibir_operacion(*conexion);

		pthread_t hilo;

		switch (cod_op)
		{
		case HANDSHAKE_CPU:
			pthread_create(&hilo, NULL, atender_cpu, conexion);
			pthread_detach(hilo);
			break;
		case HANDSHAKE_IO:
			pthread_create(&hilo, NULL, atender_io, conexion);
			pthread_detach(hilo);
			break;
		default:
			log_error(logger, "No recibi un handshake");
			return;
		}
	}
}

void handshake(char *pid0, int conexion)
{
	t_paquete *paquete = crear_paquete(HANDSHAKE_KERNEL_SCHEDULER);
	agregar_a_paquete(paquete, &pid0, (strlen(pid0) + 1));
	enviar_paquete(paquete, conexion);
	eliminar_paquete(paquete);
}

void crear_proceso(char *nombre_archivo, int prioridad)
{
	pthread_mutex_lock(&mutex_estado_new);

	t_proceso *proceso = malloc(sizeof(t_proceso));

	proceso->pid = index_pid;
	proceso->path = string_duplicate(nombre_archivo);
	proceso->prioridad = prioridad;
	proceso->estado = NEW;

	index_pid++;

	queue_push(estado_new, proceso);

	// mandarle a golsho el pid y nombre aca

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

void destruir_proceso(void *elemento)
{
	t_proceso *proc = (t_proceso *)elemento;
	free(proc->path); // Liberamos el string
	free(proc);		  // Liberamos el struct
}

void *escuchar_kernel_memory(void *arg)
{
	log_info(logger, "Hilo de escucha de Kernel Memory iniciado");

	while (1)
	{
		int cod_op = recibir_operacion(conexion_kernel_memory);

		switch (cod_op)
		{
		case RESPUESTA_CREAR_PROCESO:
			// Acá vas a recibir el OK de memoria cuando el PLP le pida crear un proceso
			t_list *paquete = recibir_paquete(conexion_kernel_memory);

			// ... lógica para manejar la respuesta ...

			list_destroy_and_destroy_elements(paquete, free);
			break;

		case RESPUESTA_ESPACIO_MEMORIA:
			// Otra operación que tenés en tu hello.h
			break;

		case -1:
			log_error(logger, "Kernel Memory se desconectó trágicamente.");
			return NULL; // Se apaga el hilo

		default:
			log_warning(logger, "Operacion desconocida recibida de Kernel Memory: %d", cod_op);
			break;
		}
	}
	return NULL;
}
