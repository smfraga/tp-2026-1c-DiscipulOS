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
pthread_t hilo_pcp;
pthread_t hilo_plp;
pthread_t hilo_memory;
pthread_mutex_t mutex_lista_cpu;
pthread_mutex_t mutex_conexion_memory;
sem_t sem_respuesta_crear_proceso;
int conexion_kernel_memory;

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
	estado_ready = list_create();
	pthread_mutex_init(&mutex_estado_ready, NULL);
	sem_init(&sem_ready, 0, 0);
	pthread_mutex_init(&mutex_lista_cpu, NULL);
	pthread_mutex_init(&mutex_conexion_memory, NULL);
	sem_init(&sem_respuesta_crear_proceso, 0, 0);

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

	// --- creo proceso incial
	log_info(logger, "Creando proceso inicial con path: %s", path_incial);
	crear_proceso(path_incial, 0);
	// ------------------------------------

	esperar_conexiones(server_fd);

	// libero memoria

	liberar_conexion(conexion_kernel_memory);
	queue_destroy_and_destroy_elements(estado_new, destruir_proceso);
	sem_destroy(&sem_hay_en_estado_new);
	pthread_mutex_destroy(&mutex_estado_new);
	sem_destroy(&sem_respuesta_crear_proceso);
	list_destroy_and_destroy_elements(lista_conexiones_cpu, free);
	list_destroy_and_destroy_elements(lista_conexiones_io, free);
	list_destroy_and_destroy_elements(estado_ready, destruir_proceso);
	pthread_mutex_destroy(&mutex_estado_ready);
    pthread_mutex_destroy(&mutex_lista_cpu);
    pthread_mutex_destroy(&mutex_conexion_memory);
    sem_destroy(&sem_ready);
	log_destroy(logger);
	config_destroy(config);

	return 0;
}

void *planificador_largo_plazo(void *arg)
{
	while (1)
	{
		// espero a que alguien haga sem_post desde crear_proceso y haya dado el ok
		sem_wait(&sem_hay_en_estado_new);
		sem_wait(&sem_respuesta_crear_proceso);
		pthread_mutex_lock(&mutex_estado_new);

		t_proceso *proceso = queue_pop(estado_new);
		pthread_mutex_unlock(&mutex_estado_new);

		proceso->estado = READY;

		pthread_mutex_lock(&mutex_estado_ready);
		list_add(estado_ready, proceso);
		pthread_mutex_unlock(&mutex_estado_ready);

		log_info(logger, "## (%d) Pasa del estado NEW al estado READY", proceso->pid);

		sem_post(&sem_ready);
	}

	return NULL;
}

void *planificador_corto_plazo(void *arg)
{
	while (1)
	{

		sem_wait(&sem_ready);

		pthread_mutex_lock(&mutex_estado_ready);
		t_proceso *proceso_a_ejecutar = list_remove(estado_ready, 0);
		pthread_mutex_unlock(&mutex_estado_ready);

		// aca iria toda la logica de plani

		// proceso_a_ejecutar->estado = EXEC;

		// 4. Log obligatorio de la cátedra
		log_info(logger, "## (%d) Pasa del estado READY al estado EXEC", proceso_a_ejecutar->pid);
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
	cpu->ocupada = 0;

	log_info(logger, "## CPU %d Conectada", id);

	agregar_cpu_a_lista(cpu);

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
			return; // ver si aca dejamos asi o continue
		}
	}
}

void handshake(char *pid0, int conexion)
{
	t_paquete *paquete = crear_paquete(HANDSHAKE_KERNEL_SCHEDULER);
	agregar_a_paquete(paquete, pid0, (strlen(pid0) + 1));
	enviar_paquete(paquete, conexion);
	eliminar_paquete(paquete);
}

void crear_proceso(char *nombre_archivo, int prioridad)
{
	t_proceso *proceso = malloc(sizeof(t_proceso));
	proceso->path = string_duplicate(nombre_archivo);
	proceso->prioridad = prioridad;
	proceso->estado = NEW;

	pthread_mutex_lock(&mutex_estado_new);

	proceso->pid = index_pid;
	index_pid++;
	queue_push(estado_new, proceso);

	pthread_mutex_unlock(&mutex_estado_new);

	// le mando al KM el nuevo proceso
	enviar_nuevo_proceso_a_km(proceso);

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
		case INIT_PROC:
			paquete = recibir_paquete(conexion);

			nombre_archivo = (char *)list_get(paquete, 0);
			prioridad = *(int *)list_get(paquete, 1);

			crear_proceso(nombre_archivo, prioridad);

			list_destroy_and_destroy_elements(paquete, free);
			break;

		case CPU_DISPONIBLE:
			
			paquete = recibir_paquete(conexion);
			marcar_cpu_libre(id_cpu);

			log_debug(logger, "## CPU %d se reportó como DISPONIBLE", id_cpu); 

			
			list_destroy_and_destroy_elements(paquete, free);

			// --- ALERTA DE SPOILER PARA EL PLANIFICADOR DE CORTO PLAZO ---
			// Aca muy pronto vas a tener que agregar un: sem_post(&sem_cpus_libres);
			// -------------------------------------------------------------
			break;
		case -1:
			log_error(logger, "CPU %d desconectado", id_cpu);
			sacar_cpu_de_lista_por_id(id_cpu);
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
		t_list *paquete;
		int *pid;

		switch (cod_op)
		{
		case RESPUESTA_CREAR_PROCESO:

			paquete = recibir_paquete(conexion_kernel_memory);
			sem_post(&sem_respuesta_crear_proceso);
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

void agregar_cpu_a_lista(conexion_cpu *cpu)
{
	pthread_mutex_lock(&mutex_lista_cpu);
	list_add(lista_conexiones_cpu, cpu);
	pthread_mutex_unlock(&mutex_lista_cpu);
}

void sacar_cpu_de_lista_por_id(int id_cpu)
{
	pthread_mutex_lock(&mutex_lista_cpu);

	for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
	{
		conexion_cpu *cpu_actual = list_get(lista_conexiones_cpu, i);

		if (cpu_actual->id == id_cpu)
		{

			list_remove(lista_conexiones_cpu, i);
			free(cpu_actual);
			break;
		}
	}

	pthread_mutex_unlock(&mutex_lista_cpu);
}

int obtener_grado_multiprocesamiento_actual()
{
	int cantidad_procesos;

	pthread_mutex_lock(&mutex_estado_ready);

	cantidad_procesos = list_size(estado_ready);

	pthread_mutex_unlock(&mutex_estado_ready);

	return cantidad_procesos;
}

void enviar_nuevo_proceso_a_km(t_proceso *proceso)
{
	t_paquete *paquete_km = crear_paquete(CREAR_PROCESO);

	agregar_a_paquete(paquete_km, &(proceso->pid), sizeof(int));

	int tamanio_path = strlen(proceso->path) + 1;
	agregar_a_paquete(paquete_km, proceso->path, tamanio_path);

	pthread_mutex_lock(&mutex_conexion_memory);
	enviar_paquete(paquete_km, conexion_kernel_memory);
	pthread_mutex_unlock(&mutex_conexion_memory);

	eliminar_paquete(paquete_km);
}

void marcar_cpu_libre(int id_cpu)
{
	pthread_mutex_lock(&mutex_lista_cpu);

	for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
	{
		conexion_cpu *cpu_actual = list_get(lista_conexiones_cpu, i);

		if (cpu_actual->id == id_cpu)
		{
			cpu_actual->ocupada = false;
			break;
		}
	}
	pthread_mutex_unlock(&mutex_lista_cpu);
}