// KERNEL SCHEDULER - tiago e ilo

#include "kernel_scheduler.h"

t_list *lista_conexiones_cpu;
t_list *lista_conexiones_io;
t_queue *estado_new;
int index_pid;
pthread_mutex_t mutex_estado_new;
sem_t sem_hay_en_estado_new;

bool compactacion_en_curso;
bool bsod_en_curso;
int indice_des_suspension;
int contador_suspensiones;

t_list *estado_ready;
pthread_mutex_t mutex_estado_ready;
sem_t sem_ready;
pthread_t hilo_pcp;
pthread_t hilo_plp;
pthread_t hilo_memory;
pthread_mutex_t mutex_lista_cpu;
pthread_mutex_t mutex_conexion_memory;
pthread_mutex_t mutex_lista_io;
sem_t sem_respuesta_crear_proceso;
int conexion_kernel_memory;
sem_t sem_cpus_libres;
char *algoritmo_planificacion;
int quantum_rr;

t_list *estado_block;
t_list *estado_susp_block;
t_list *estado_susp_ready;

pthread_mutex_t mutex_estado_block;
pthread_mutex_t mutex_estado_susp_block;
pthread_mutex_t mutex_estado_susp_ready;

int suspension_timeout;

t_list *lista_mutex;
pthread_mutex_t mutex_lista_mutex;

t_list **colas_cmn;
char **algoritmos_cmn;
int cantidad_colas_cmn;
bool desalojo_habilitado;

t_list *lista_procesos;
pthread_mutex_t mutex_lista_procesos;

int main(int argc, char *argv[])
{

	error_argumentos(argc, 2);

	t_config *config;
	char *puerto;
	char *puerto_interrupciones;
	char *archivo_config = argv[1];
	lista_conexiones_cpu = list_create();
	lista_conexiones_io = list_create();
	char *path_incial = argv[2];
	index_pid = 0; // contador para el id de procesos.
	config = procesar_config(archivo_config);
	t_log_level log_level = procesar_log_level(config);
	estado_new = queue_create();
	pthread_mutex_init(&mutex_estado_new, NULL);
	pthread_mutex_init(&mutex_lista_io, NULL);
	sem_init(&sem_hay_en_estado_new, 0, 0);
	estado_ready = list_create();
	pthread_mutex_init(&mutex_estado_ready, NULL);
	sem_init(&sem_ready, 0, 0);
	pthread_mutex_init(&mutex_lista_cpu, NULL);
	pthread_mutex_init(&mutex_conexion_memory, NULL);
	sem_init(&sem_respuesta_crear_proceso, 0, 0);
	sem_init(&sem_cpus_libres, 0, 0);

	estado_block = list_create();
	estado_susp_block = list_create();
	estado_susp_ready = list_create();
	pthread_mutex_init(&mutex_estado_block, NULL);
	pthread_mutex_init(&mutex_estado_susp_block, NULL);
	pthread_mutex_init(&mutex_estado_susp_ready, NULL);

	lista_mutex = list_create();
	pthread_mutex_init(&mutex_lista_mutex, NULL);

	char *alg_temp = config_get_string_value(config, "PLANIFICATION_ALGORITHM");
	algoritmo_planificacion = string_duplicate(alg_temp);
	quantum_rr = config_get_int_value(config, "RR_QUANTUM");
	suspension_timeout = config_get_int_value(config, "SUSPENSION_TIMEOUT");

	algoritmos_cmn = NULL;
	cantidad_colas_cmn = 0;
	desalojo_habilitado = false;

	char *preemption_str = config_get_string_value(config, "QUEUE_PREEMPTION");
	if (preemption_str != NULL)
	{
		desalojo_habilitado = (strcmp(preemption_str, "TRUE") == 0);
	}

	// RECIÉN SI EL ALGORITMO ES CMN, leemos sus parámetros obligatorios
	if (strcmp(algoritmo_planificacion, "CMN") == 0)
	{
		algoritmos_cmn = config_get_array_value(config, "QUEUES_ALGORITHMS");
		if (algoritmos_cmn == NULL)
		{
			log_error(logger, "Error fatal: El algoritmo es CMN pero falta 'QUEUES_ALGORITHMS' en el .config");
			abort();
		}

		cantidad_colas_cmn = string_array_size(algoritmos_cmn);

		colas_cmn = malloc(sizeof(t_list *) * cantidad_colas_cmn);
		for (int i = 0; i < cantidad_colas_cmn; i++)
		{
			colas_cmn[i] = list_create();
		}
	}

	compactacion_en_curso = false;
	bsod_en_curso = false;
	indice_des_suspension = 0;
	contador_suspensiones = 0;

	lista_procesos = list_create();
	pthread_mutex_init(&mutex_lista_procesos, NULL);

	logger = iniciar_logger("kernel_scheduler.log", "KERNEL_SCHEDULER", log_level);

	puerto = procesar_puerto(config);

	puerto_interrupciones = config_get_string_value(config, "PUERTO_INTERRUPCIONES");
	if (puerto_interrupciones == NULL)
	{
		log_error(logger, "Falta el puerto_interrupciones en el config");
		abort();
	}

	int server_fd = iniciar_servidor(puerto);
	int server_interrupciones_fd = iniciar_servidor(puerto_interrupciones);

	conexion_kernel_memory = conectar_con_modulo("IP_KERNEL_MEMORY", "PUERTO_KERNEL_MEMORY", config); // CONEXION COMO CLIENTE
	log_info(logger, "## Conectado a Kernel Memory");

	handshake(index_pid, conexion_kernel_memory);

	// creo hilo para escuchar a la memory
	pthread_create(&hilo_memory, NULL, escuchar_kernel_memory, NULL);
	pthread_detach(hilo_memory);

	// 2 hilos de planificadores

	// largo plazo
	pthread_create(&hilo_plp, NULL, planificador_largo_plazo, NULL);
	pthread_detach(hilo_plp);

	// corto plazo

	pthread_create(&hilo_pcp, NULL, planificador_corto_plazo, NULL);
	pthread_detach(hilo_pcp);

	// --- creo proceso incial
	log_debug(logger, "Creando proceso inicial con path: %s", path_incial);
	crear_proceso(path_incial, 0);
	// ------------------------------------

	esperar_conexiones(server_fd, server_interrupciones_fd);

	// libero memoria

	// liberar_conexion(conexion_kernel_memory);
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
	list_destroy_and_destroy_elements(estado_block, free);
	list_destroy_and_destroy_elements(estado_susp_block, free);
	list_destroy_and_destroy_elements(estado_susp_ready, free);
	list_destroy_and_destroy_elements(lista_procesos, free);
	pthread_mutex_destroy(&mutex_estado_block);
	pthread_mutex_destroy(&mutex_estado_susp_block);
	pthread_mutex_destroy(&mutex_estado_susp_ready);
	pthread_mutex_destroy(&mutex_lista_procesos);
	sem_destroy(&sem_ready);
	log_destroy(logger);
	config_destroy(config);
	sem_destroy(&sem_cpus_libres);
	free(algoritmo_planificacion);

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

		// 1. Validamos que la prioridad exista antes de hacer nada
		if (strcmp(algoritmo_planificacion, "CMN") == 0 && (proceso->prioridad < 0 || proceso->prioridad >= cantidad_colas_cmn))
		{
			log_error(logger, "Proceso PID %d descartado: Prioridad %d fuera de rango.", proceso->pid, proceso->prioridad);

			// ¡Importante! Le avisamos a Memoria que lo borre para que no ocupe espacio fantasma
			t_paquete *paquete_fin = crear_paquete(FINALIZAR_PROCESO);
			agregar_a_paquete(paquete_fin, &(proceso->pid), sizeof(int));
			pthread_mutex_lock(&mutex_conexion_memory);
			enviar_paquete(paquete_fin, conexion_kernel_memory);
			pthread_mutex_unlock(&mutex_conexion_memory);
			eliminar_paquete(paquete_fin);

			pthread_mutex_lock(&mutex_lista_procesos);
			remover_proceso_de_lista_por_pid(lista_procesos, proceso->pid);
			pthread_mutex_unlock(&mutex_lista_procesos);

			destruir_proceso(proceso);
			continue; // Abortamos este ciclo y pasamos al siguiente proceso en NEW
		}

		// 2. Si es legal, le cambiamos el estado y logueamos
		proceso->estado = READY;
		log_info(logger, "## (%d) Pasa del estado NEW al estado READY", proceso->pid);

		// 3. Usamos tu nueva función enrutadora para meterlo en la cola correcta
		encolar_en_ready(proceso, false);
	}

	return NULL;
}

void *planificador_corto_plazo(void *arg)
{
	while (1)
	{

		// Barrera de compactación: Si estamos compactando, el PCP se pausa acá.
		/*	while (compactacion_en_curso)
			{
				usleep(10000); // Duerme 10ms y vuelve a chequear para no quemar CPU
			}
			// esperamos proceso y CPU libre
			sem_wait(&sem_ready);
			sem_wait(&sem_cpus_libres);

			*/

		sem_wait(&sem_ready);
		sem_wait(&sem_cpus_libres);

		if (compactacion_en_curso || bsod_en_curso)
		{
			// Devolvemos los tickets porque no podemos despachar ahora
			sem_post(&sem_ready);
			sem_post(&sem_cpus_libres);
			usleep(10000);
			continue; // Volvemos a empezar el ciclo
		}

		t_proceso *proceso_a_ejecutar = obtener_siguiente_proceso_ready();

		// marco cpu ocupada
		int id_cpu;
		int conexion_int;
		int socket_cpu = obtener_y_ocupar_cpu(&id_cpu, &conexion_int, proceso_a_ejecutar);

		proceso_a_ejecutar->estado = EXEC;
		log_info(logger, "## (%d) Pasa del estado READY al estado EXEC", proceso_a_ejecutar->pid);

		// ENVÍO EL PROCESO A LA CPU
		int chequea_interrupcion = 0;
		t_paquete *paquete_cpu = crear_paquete(EJECUTAR_PROCESO);
		agregar_a_paquete(paquete_cpu, &(proceso_a_ejecutar->pid), sizeof(int));
		agregar_a_paquete(paquete_cpu, &chequea_interrupcion, sizeof(int));

		enviar_paquete(paquete_cpu, socket_cpu);
		eliminar_paquete(paquete_cpu);

		// 6. Bifurcación de Algoritmos
		char *algoritmo_a_usar = algoritmo_planificacion;

		if (strcmp(algoritmo_planificacion, "CMN") == 0)
		{
			algoritmo_a_usar = algoritmos_cmn[proceso_a_ejecutar->prioridad];
		}

		if (strcmp(algoritmo_a_usar, "FIFO") == 0)
		{
			// En FIFO no se lanza quantum
		}
		else if (strcmp(algoritmo_a_usar, "RR") == 0)
		{
			t_args_quantum *args_q = malloc(sizeof(t_args_quantum));
			args_q->id_cpu = id_cpu;
			args_q->socket_cpu = socket_cpu;
			args_q->conexion_int = conexion_int;
			args_q->pid_esperado = proceso_a_ejecutar->pid;

			pthread_t hilo_q;
			pthread_create(&hilo_q, NULL, hilo_cronometro_rr, args_q);
			pthread_detach(hilo_q);
		}
	}

	return NULL;
}
void *atender_cpu(void *args)
{

	args_con_cpu *argumentos = (args_con_cpu *)args;

	int conex_cpu = *(argumentos->conexion);
	int conex_int = *(argumentos->conexion_int);

	free(argumentos->conexion);
	free(argumentos->conexion_int);
	free(argumentos);

	t_list *datos_cpu = recibir_paquete(conex_cpu);
	int id = *(int *)list_get(datos_cpu, 0);
	list_destroy_and_destroy_elements(datos_cpu, free);

	conexion_cpu *cpu = malloc(sizeof(conexion_cpu));
	cpu->conexion = conex_cpu;
	cpu->conexion_int = conex_int; // Guardamos el puerto para futuras interrupciones
	cpu->id = id;
	cpu->ocupada = false;
	cpu->esperando_respuesta_memoria = false;
	cpu->proceso_actual = NULL;

	log_debug(logger, "## CPU %d Conectada (Dispatch: %d, Interrupt: %d)", id, conex_cpu, conex_int);
	log_info(logger, "## CPU %d Conectada", id);

	agregar_cpu_a_lista(cpu);

	recibir_operaciones_cpu(conex_cpu, id);

	log_warning(logger, "La CPU %d se ha desconectado", id);
	liberar_conexion(conex_cpu);
	liberar_conexion(conex_int);

	return NULL;
}

void *atender_io(void *arg)
{

	int conexion_io_socket = *(int *)arg;
	free(arg);

	t_list *paquete_handshake = recibir_paquete(conexion_io_socket);
	t_tipo_io tipo_del_modulo = *(t_tipo_io *)list_get(paquete_handshake, 0);
	list_destroy_and_destroy_elements(paquete_handshake, free);

	registrar_nuevo_io(conexion_io_socket, tipo_del_modulo);

	recibir_respuestas_io(conexion_io_socket);

	log_warning(logger, "El Módulo IO (Socket %d) se ha desconectado", conexion_io_socket);
	liberar_conexion(conexion_io_socket);

	return NULL;
}
void esperar_conexiones(int server_fd, int server_interrupciones_fd)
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
			int *conexion_int = malloc(sizeof(int));
			*conexion_int = accept(server_interrupciones_fd, NULL, NULL);
			int cod_op = recibir_operacion(*conexion_int);
			if (cod_op != HANDSHAKE_CPU)
			{
				log_error(logger, "No recibi un handshake");
				return; // ver si aca dejamos asi o continue
			}

			args_con_cpu *args = malloc(sizeof(args_con_cpu));
			args->conexion = conexion;
			args->conexion_int = conexion_int;

			pthread_create(&hilo, NULL, atender_cpu, args);
			pthread_detach(hilo);
			break;
		case HANDSHAKE_IO:
			pthread_create(&hilo, NULL, atender_io, conexion);
			pthread_detach(hilo);
			break;
		default:
			log_error(logger, "No recibi un handshakeeeee");
			return; // ver si aca dejamos asi o continue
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
	proceso->path = string_duplicate(nombre_archivo);
	proceso->prioridad = prioridad;
	proceso->prioridad_original = prioridad;
	proceso->estado = NEW;
	proceso->id_bloqueo = 0;
	proceso->tamanio_io_pendiente = 0;
	proceso->tiene_escritura_pendiente = false;
	proceso->dir_logica_pendiente = 0;
	proceso->tam_pendiente = 0;
	proceso->texto_pendiente = NULL;

	pthread_mutex_lock(&mutex_estado_new);

	proceso->pid = index_pid;
	index_pid++;

	log_info(logger, "## (%d) Se crea el proceso - Estado: NEW", proceso->pid);

	queue_push(estado_new, proceso);

	pthread_mutex_unlock(&mutex_estado_new);

	// le mando al KM el nuevo proceso
	enviar_nuevo_proceso_a_km(proceso);

	pthread_mutex_lock(&mutex_lista_procesos);
	list_add(lista_procesos, proceso);
	pthread_mutex_unlock(&mutex_lista_procesos);

	sem_post(&sem_hay_en_estado_new);
}

void recibir_operaciones_cpu(int conexion, int id_cpu)
{
	while (1)
	{
		int cod_op = recibir_operacion(conexion);
		t_list *paquete;

		switch (cod_op)
		{
		case SYSCALL:
		{
			paquete = recibir_paquete(conexion);
			cod_instruccion syscall = *(cod_instruccion *)list_get(paquete, 0);
			int pid = *(int *)list_get(paquete, 1);
			procesar_syscall(syscall, pid, conexion, id_cpu, paquete);
			break;
		}
		case CPU_DISPONIBLE:
		{
			paquete = recibir_paquete(conexion);
			marcar_cpu_libre(id_cpu);

			log_debug(logger, "## CPU %d se reportó como DISPONIBLE", id_cpu);

			list_destroy_and_destroy_elements(paquete, free);

			sem_post(&sem_cpus_libres);
			break;
		}
		case SEG_FAULT:
			paquete = recibir_paquete(conexion);
			int pid = *(int *)list_get(paquete, 0);
			terminar_proceso_segfault(pid, id_cpu, paquete);
			break;

		case FIN_QUANTUM:
		{
			// 1. Limpiamos el socket recibiendo el paquete (CPU te manda el PID adentro)
			paquete = recibir_paquete(conexion);
			list_destroy_and_destroy_elements(paquete, free);

			// 2. Desvinculamos al proceso de la butaca de la CPU
			t_proceso *proceso_desalojado = liberar_cpu_y_obtener_proceso(id_cpu);
			if (proceso_desalojado != NULL)
			{
				sem_post(&sem_cpus_libres);
			}

			if (bsod_en_curso)
			{
				if (proceso_desalojado != NULL)
				{
					finalizar_proceso_por_bsod(proceso_desalojado);
				}
				break;
			}

			// 3. Log obligatorio de la cátedra para el desalojo
			log_info(logger, "## (%d) - Desalojado por fin de quantum", proceso_desalojado->pid);
			

			proceso_desalojado->estado = READY;
			log_info(logger, "## (%d) Pasa del estado EXEC al estado READY", proceso_desalojado->pid);
			encolar_en_ready(proceso_desalojado, false);

			break;
		}
		case BSOD:
		{
			paquete = recibir_paquete(conexion);
			int pid_recibido = *(int *)list_get(paquete, 0);
			log_debug(logger, "## (%d) - Desalojado por BSOD", pid_recibido);
			t_proceso *proc_a_finalizar = liberar_cpu_y_obtener_proceso(id_cpu);
			if (proc_a_finalizar != NULL)
			{
				sem_post(&sem_cpus_libres);
				finalizar_proceso_por_bsod(proc_a_finalizar);
			}
			list_destroy_and_destroy_elements(paquete, free);
			break;
		}
		case DESALOJO_POR_PRIORIDAD:
		{
			paquete = recibir_paquete(conexion);
			list_destroy_and_destroy_elements(paquete, free);

			t_proceso *proceso_desalojado = liberar_cpu_y_obtener_proceso(id_cpu);
			if (proceso_desalojado != NULL)
			{
				sem_post(&sem_cpus_libres);
			}

			if (bsod_en_curso)
			{
				if (proceso_desalojado != NULL)
				{
					finalizar_proceso_por_bsod(proceso_desalojado);
				}
				break;
			}

			proceso_desalojado->estado = READY;
			log_info(logger, "## (%d) Pasa del estado EXEC al estado READY", proceso_desalojado->pid);
			encolar_en_ready(proceso_desalojado, false);

			break;
		}
		case -1:
		{
			log_error(logger, "CPU %d desconectado", id_cpu);
			sacar_cpu_de_lista_por_id(id_cpu);
			return;
		}
		default:
			break;
		}
	}
}

void procesar_syscall(cod_instruccion syscall, int pid, int conexion, int id_cpu, t_list *paquete)
{
	char *nombre_archivo;
	int prioridad;

	if (bsod_en_curso)
	{
		t_proceso *proc_a_finalizar = liberar_cpu_y_obtener_proceso(id_cpu);
		if (proc_a_finalizar != NULL)
		{
			sem_post(&sem_cpus_libres);
			finalizar_proceso_por_bsod(proc_a_finalizar);
		}
		list_destroy_and_destroy_elements(paquete, free);
		return;
	}

	switch (syscall)
	{
	case INIT_PROC:
	{
		log_info(logger, "## (%d) - Solicitó syscall: INIT_PROC", pid);
		nombre_archivo = (char *)list_get(paquete, 2);
		prioridad = *(int *)list_get(paquete, 3);

		crear_proceso(nombre_archivo, prioridad);

		t_proceso *proceso_creador = liberar_cpu_y_obtener_proceso(id_cpu);

		proceso_creador->estado = READY;
		log_info(logger, "## (%d) Pasa del estado EXEC al estado READY", proceso_creador->pid);

		// 1. Mandamos al proceso padre al enrutador (él se encarga del mutex y de sem_ready)
		encolar_en_ready(proceso_creador, false);

		// 2. Avisamos que la CPU se liberó para que otro la pueda agarrar
		sem_post(&sem_cpus_libres);

		list_destroy_and_destroy_elements(paquete, free);
		break;
	}
	case EXIT:
	{
		log_info(logger, "## (%d) - Solicitó syscall: EXIT", pid);
		terminar_proceso(pid, id_cpu, paquete);
		break;
	}
	case SLEEP:
	{
		log_info(logger, "## (%d) - Solicitó syscall: SLEEP", pid);
		int tiempo_sleep = *(int *)list_get(paquete, 2);
		list_destroy_and_destroy_elements(paquete, free);

		t_proceso *proceso_bloqueado = liberar_cpu_y_obtener_proceso(id_cpu);
		sem_post(&sem_cpus_libres);

		proceso_bloqueado->estado = BLOCK;
		log_info(logger, "## (%d) Pasa del estado EXEC al estado BLOCK", proceso_bloqueado->pid);

		proceso_bloqueado->id_bloqueo++;

		pthread_mutex_lock(&mutex_estado_block);
		list_add(estado_block, proceso_bloqueado);
		pthread_mutex_unlock(&mutex_estado_block);

		t_args_suspension *args_suspension = malloc(sizeof(t_args_suspension));
		args_suspension->pid = proceso_bloqueado->pid;
		args_suspension->id_bloqueo_esperado = proceso_bloqueado->id_bloqueo;

		pthread_t hilo_suspension;
		pthread_create(&hilo_suspension, NULL, hilo_cronometro_suspension, args_suspension);
		pthread_detach(hilo_suspension);

		t_peticion_io *peticion = malloc(sizeof(t_peticion_io));
		peticion->proceso = proceso_bloqueado;
		peticion->operacion = SLEEP;
		peticion->tiempo_sleep = tiempo_sleep;

		mandar_o_encolar_io(peticion);

		// --- PRÓXIMAMENTE: PLANIFICADOR MEDIANO PLAZO ---
		break;
	}
	case STDIN:
	{

		int direccion_logica = *(int *)list_get(paquete, 2);
		int tamanio_a_leer = *(int *)list_get(paquete, 3);
		list_destroy_and_destroy_elements(paquete, free);

		t_proceso *proceso_stdin = liberar_cpu_y_obtener_proceso(id_cpu);
		sem_post(&sem_cpus_libres);

		proceso_stdin->estado = BLOCK;
		log_info(logger, "## (%d) - Solicitó syscall: STDIN", proceso_stdin->pid);
		log_info(logger, "## (%d) Pasa del estado EXEC al estado BLOCK", proceso_stdin->pid);

		proceso_stdin->id_bloqueo++;

		pthread_mutex_lock(&mutex_estado_block);
		list_add(estado_block, proceso_stdin);
		pthread_mutex_unlock(&mutex_estado_block);

		t_args_suspension *args_suspension = malloc(sizeof(t_args_suspension));
		args_suspension->pid = proceso_stdin->pid;
		args_suspension->id_bloqueo_esperado = proceso_stdin->id_bloqueo;

		pthread_t hilo_suspension;
		pthread_create(&hilo_suspension, NULL, hilo_cronometro_suspension, args_suspension);
		pthread_detach(hilo_suspension);

		// STDIN: Pedimos la info al usuario PRIMERO.
		t_peticion_io *peticion = malloc(sizeof(t_peticion_io));
		peticion->proceso = proceso_stdin;
		peticion->operacion = STDIN;
		peticion->direccion_logica = direccion_logica;
		peticion->tamanio = tamanio_a_leer;
		peticion->texto_a_imprimir = NULL;

		mandar_o_encolar_io(peticion);
		break;
	}

	case STDOUT:
	{
		int direccion_logica = *(int *)list_get(paquete, 2);
		int tamanio_a_imprimir = *(int *)list_get(paquete, 3);
		list_destroy_and_destroy_elements(paquete, free);

		t_proceso *proceso_stdout = liberar_cpu_y_obtener_proceso(id_cpu);
		sem_post(&sem_cpus_libres);

		proceso_stdout->estado = BLOCK;
		log_info(logger, "## (%d) - Solicitó syscall: STDOUT", proceso_stdout->pid);
		log_info(logger, "## (%d) Pasa del estado EXEC al estado BLOCK", proceso_stdout->pid);

		proceso_stdout->id_bloqueo++;

		pthread_mutex_lock(&mutex_estado_block);
		list_add(estado_block, proceso_stdout);
		pthread_mutex_unlock(&mutex_estado_block);

		t_args_suspension *args_suspension = malloc(sizeof(t_args_suspension));
		args_suspension->pid = proceso_stdout->pid;
		args_suspension->id_bloqueo_esperado = proceso_stdout->id_bloqueo;

		pthread_t hilo_suspension;
		pthread_create(&hilo_suspension, NULL, hilo_cronometro_suspension, args_suspension);
		pthread_detach(hilo_suspension);

		// --- ACÁ GUARDAMOS LA DATA EN EL PCB ---
		proceso_stdout->tamanio_io_pendiente = tamanio_a_imprimir;

		// STDOUT: Pedimos la info a KM PRIMERO. (Golsho y Shirly deben atajar PID + Dir + Tamaño)
		t_paquete *paquete_km = crear_paquete(SOLICITUD_LECTURA_MEMORIA);
		agregar_a_paquete(paquete_km, &(proceso_stdout->pid), sizeof(int));
		agregar_a_paquete(paquete_km, &direccion_logica, sizeof(int));
		agregar_a_paquete(paquete_km, &tamanio_a_imprimir, sizeof(int));

		enviar_paquete(paquete_km, conexion_kernel_memory);
		eliminar_paquete(paquete_km);

		break;
	}
	case MUTEX_CREATE:
	{
		log_info(logger, "## (%d) - Solicitó syscall: MUTEX_CREATE", pid);
		char *nombre_mutex = list_get(paquete, 2);
		pthread_mutex_lock(&mutex_lista_mutex);
		if (buscar_mutex_por_nombre(nombre_mutex) == NULL)
		{
			t_mutex *nuevo_mutex = malloc(sizeof(t_mutex));
			nuevo_mutex->nombre = string_duplicate(nombre_mutex);
			nuevo_mutex->owner_pid = -1;
			nuevo_mutex->cola_bloqueados = queue_create();
			list_add(lista_mutex, nuevo_mutex);
			log_debug(logger, "Mutex creado: %s", nombre_mutex);
		}
		pthread_mutex_unlock(&mutex_lista_mutex);

		// --- Lógica tipo INIT_PROC (Ceder CPU) ---
		t_proceso *proceso_actual = liberar_cpu_y_obtener_proceso(id_cpu);

		proceso_actual->estado = READY;
		log_info(logger, "## (%d) Pasa del estado EXEC al estado READY", proceso_actual->pid);

		// 1. Mandamos al proceso al enrutador (él se encarga del mutex y de sem_ready)
		encolar_en_ready(proceso_actual, false);

		// 2. ¡LIBERAMOS LA CPU PARA EL PCP!
		sem_post(&sem_cpus_libres);

		list_destroy_and_destroy_elements(paquete, free);
		break;
	}

	case MUTEX_LOCK:
	{
		log_info(logger, "## (%d) - Solicitó syscall: MUTEX_LOCK", pid);
		char *nombre_mutex = list_get(paquete, 2);

		t_proceso *proceso_solicitante = NULL;
		pthread_mutex_lock(&mutex_lista_cpu);
		for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
		{
			conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
			if (cpu->id == id_cpu)
			{
				proceso_solicitante = cpu->proceso_actual;
				break;
			}
		}
		pthread_mutex_unlock(&mutex_lista_cpu);

		pthread_mutex_lock(&mutex_lista_mutex);
		t_mutex *m = buscar_mutex_por_nombre(nombre_mutex);

		if (m == NULL)
		{
			log_error(logger, "Proceso %d pidió LOCK de mutex inexistente: %s", proceso_solicitante->pid, nombre_mutex);
			pthread_mutex_unlock(&mutex_lista_mutex);
			list_destroy_and_destroy_elements(paquete, free);
			break;
		}

		if (m->owner_pid == -1)
		{
			// El mutex está libre, se lo apropia
			m->owner_pid = proceso_solicitante->pid;
			log_info(logger, "## (%d) Toma el Mutex %s", proceso_solicitante->pid, nombre_mutex);
			pthread_mutex_unlock(&mutex_lista_mutex);

			// --- Lógica tipo INIT_PROC (Ceder CPU con la llave en mano) ---
			liberar_cpu_y_obtener_proceso(id_cpu);

			proceso_solicitante->estado = READY;
			log_info(logger, "## (%d) Pasa del estado EXEC al estado READY", proceso_solicitante->pid);

			// 1. Mandamos al proceso al enrutador (él se encarga del mutex y de sem_ready)
			encolar_en_ready(proceso_solicitante, false);

			// 2. ¡LIBERAMOS LA CPU PARA EL PCP!
			sem_post(&sem_cpus_libres);
		}
		else
		{
			// El mutex está ocupado, se bloquea
			log_debug(logger, "Mutex %s ocupado por %d. PID %d se bloquea", nombre_mutex, m->owner_pid, proceso_solicitante->pid);

			// 1. Guardamos el PID del dueño y nos encolamos
			int pid_duenio = m->owner_pid;
			queue_push(m->cola_bloqueados, proceso_solicitante);
			pthread_mutex_unlock(&mutex_lista_mutex); // ¡Liberamos el candado principal para evitar deadlocks!

			// 2. --- LÓGICA DE HERENCIA DE PRIORIDADES ---
			t_proceso *owner = NULL;
			pthread_mutex_lock(&mutex_lista_procesos);
			for (int i = 0; i < list_size(lista_procesos); i++)
			{
				t_proceso *p = list_get(lista_procesos, i);
				if (p->pid == pid_duenio)
				{
					owner = p;
					break;
				}
			}
			pthread_mutex_unlock(&mutex_lista_procesos);

			// Acordate que prioridad 0 es mayor jerarquía. Si el solicitante tiene un número menor, es más prioritario.
			if (owner != NULL && proceso_solicitante->prioridad < owner->prioridad)
			{
				int prio_anterior = owner->prioridad;
				int nueva_prio = proceso_solicitante->prioridad;

				// Bloqueamos READY para mover físicamente al dueño si es que estaba esperando en las colas
				pthread_mutex_lock(&mutex_estado_ready);
				if (strcmp(algoritmo_planificacion, "CMN") == 0 && owner->estado == READY)
				{
					remover_proceso_de_lista_por_pid(colas_cmn[prio_anterior], owner->pid);
					list_add(colas_cmn[nueva_prio], owner);
				}
				owner->prioridad = nueva_prio;
				pthread_mutex_unlock(&mutex_estado_ready);

				// Log obligatorio de la cátedra [cite: 164]
				log_info(logger, "## %d Cambio de prioridad: %d - %d", owner->pid, prio_anterior, nueva_prio);
			}
			// --------------------------------------------

			// 3. Lo sacamos de la CPU y cambiamos a BLOCK
			liberar_cpu_y_obtener_proceso(id_cpu);

			proceso_solicitante->estado = BLOCK;
			log_info(logger, "## (%d) Pasa del estado EXEC al estado BLOCK", proceso_solicitante->pid);

			proceso_solicitante->id_bloqueo++;

			pthread_mutex_lock(&mutex_estado_block);
			list_add(estado_block, proceso_solicitante);
			pthread_mutex_unlock(&mutex_estado_block);

			t_args_suspension *args_suspension_mutex = malloc(sizeof(t_args_suspension));
			args_suspension_mutex->pid = proceso_solicitante->pid;
			args_suspension_mutex->id_bloqueo_esperado = proceso_solicitante->id_bloqueo;

			pthread_t hilo_suspension;
			pthread_create(&hilo_suspension, NULL, hilo_cronometro_suspension, args_suspension_mutex);
			pthread_detach(hilo_suspension);

			sem_post(&sem_cpus_libres);
		}
		list_destroy_and_destroy_elements(paquete, free);
		break;
	}

	case MUTEX_UNLOCK:
	{
		log_info(logger, "## (%d) - Solicitó syscall: MUTEX_UNLOCK", pid);
		char *nombre_mutex = list_get(paquete, 2);

		t_proceso *proceso_liberador = NULL;
		pthread_mutex_lock(&mutex_lista_cpu);
		for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
		{
			conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
			if (cpu->id == id_cpu)
			{
				proceso_liberador = cpu->proceso_actual;
				break;
			}
		}
		pthread_mutex_unlock(&mutex_lista_cpu);

		pthread_mutex_lock(&mutex_lista_mutex);
		t_mutex *m = buscar_mutex_por_nombre(nombre_mutex);

		if (m != NULL && m->owner_pid == proceso_liberador->pid)
		{
			log_info(logger, "## (%d) Libera el Mutex %s", proceso_liberador->pid, nombre_mutex);

			if (!queue_is_empty(m->cola_bloqueados))
			{
				// Le damos el Mutex al primero de la fila
				t_proceso *proximo_duenio = queue_pop(m->cola_bloqueados);
				m->owner_pid = proximo_duenio->pid;

				// --- ARREGLO: Evaluamos si está en BLOCK o si ya cayó en SUSP_BLOCK ---
				pthread_mutex_lock(&mutex_estado_block);
				pthread_mutex_lock(&mutex_estado_susp_block);

				if (proximo_duenio->estado == BLOCK)
				{
					remover_proceso_de_lista_por_pid(estado_block, proximo_duenio->pid);
					proximo_duenio->estado = READY;
					log_info(logger, "## (%d) Pasa del estado BLOCK al estado READY", proximo_duenio->pid);

					pthread_mutex_unlock(&mutex_estado_susp_block);
					pthread_mutex_unlock(&mutex_estado_block);

					encolar_en_ready(proximo_duenio, false);
				}
				else if (proximo_duenio->estado == SUSP_BLOCK)
				{
					remover_proceso_de_lista_por_pid(estado_susp_block, proximo_duenio->pid);
					proximo_duenio->estado = SUSP_READY;
					log_info(logger, "## (%d) Pasa del estado SUSP_BLOCK al estado SUSP_READY", proximo_duenio->pid);

					pthread_mutex_unlock(&mutex_estado_susp_block);
					pthread_mutex_unlock(&mutex_estado_block);

					// Lo mandamos a la fila de los suspendidos listos
					pthread_mutex_lock(&mutex_estado_susp_ready);
					list_add(estado_susp_ready, proximo_duenio);
					pthread_mutex_unlock(&mutex_estado_susp_ready);

					// ¡ELIMINAMOS evaluar_des_suspension() DE ACÁ!
					// El proceso retiene el Mutex pero depende de los 3 casos de la memoria para volver.
				}
				else
				{
					// Por seguridad en caso de inconsistencias
					pthread_mutex_unlock(&mutex_estado_susp_block);
					pthread_mutex_unlock(&mutex_estado_block);
				}
			}
			else
			{
				// Si no hay nadie más esperando el Mutex, queda libre
				m->owner_pid = -1;
			}
		}
		else
		{
			log_warning(logger, "El PID %d intentó liberar el Mutex %s pero no era el dueño", proceso_liberador->pid, nombre_mutex);
		}
		pthread_mutex_unlock(&mutex_lista_mutex);

		// --- Lógica tipo INIT_PROC (Ceder CPU para el que liberó) ---
		liberar_cpu_y_obtener_proceso(id_cpu);

		proceso_liberador->estado = READY;
		log_info(logger, "## (%d) Pasa del estado EXEC al estado READY", proceso_liberador->pid);

		// --- LÓGICA DE RESTAURACIÓN DE PRIORIDAD ---
		if (proceso_liberador->prioridad != proceso_liberador->prioridad_original)
		{
			int prio_anterior = proceso_liberador->prioridad;
			proceso_liberador->prioridad = proceso_liberador->prioridad_original;

			// Log obligatorio de la cátedra [cite: 164]
			log_info(logger, "## %d Cambio de prioridad: %d - %d", proceso_liberador->pid, prio_anterior, proceso_liberador->prioridad);
		}
		// -------------------------------------------

		// 2. Mandamos al proceso que liberó a su cola correspondiente con la prioridad ya arreglada
		encolar_en_ready(proceso_liberador, false);

		// 3. ¡LIBERAMOS LA CPU PARA EL PCP!
		sem_post(&sem_cpus_libres);

		list_destroy_and_destroy_elements(paquete, free);
		break;
	}
	case MEM_ALLOC:
	{
		// Posición 2: ID Segmento | Posición 3: Tamaño
		int id_segmento = *(int *)list_get(paquete, 2);
		int tamanio = *(int *)list_get(paquete, 3);
		list_destroy_and_destroy_elements(paquete, free);

		log_info(logger, "## (%d) - Solicitó syscall: MEM_ALLOC", pid);

		pthread_mutex_lock(&mutex_lista_cpu);
		for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
		{
			conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
			if (cpu->id == id_cpu)
			{
				cpu->esperando_respuesta_memoria = true;
				break;
			}
		}
		pthread_mutex_unlock(&mutex_lista_cpu);

		t_paquete *paquete_km = crear_paquete(SOLICITUD_MEM_ALLOC);
		agregar_a_paquete(paquete_km, &pid, sizeof(int));
		agregar_a_paquete(paquete_km, &id_segmento, sizeof(int));
		agregar_a_paquete(paquete_km, &tamanio, sizeof(int));

		enviar_paquete(paquete_km, conexion_kernel_memory);

		eliminar_paquete(paquete_km);
		break;
	}
	case MEM_FREE:
	{
		// Posición 0: Syscall | Posición 1: PID | Posición 2: ID Segmento
		int id_segmento = *(int *)list_get(paquete, 2);
		list_destroy_and_destroy_elements(paquete, free);

		log_info(logger, "## (%d) - Solicitó syscall: MEM_FREE", pid);

		pthread_mutex_lock(&mutex_lista_cpu);
		for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
		{
			conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
			if (cpu->id == id_cpu)
			{
				cpu->esperando_respuesta_memoria = true;
				break;
			}
		}
		pthread_mutex_unlock(&mutex_lista_cpu);

		t_paquete *paquete_km = crear_paquete(SOLICITUD_MEM_FREE);
		agregar_a_paquete(paquete_km, &pid, sizeof(int));
		agregar_a_paquete(paquete_km, &id_segmento, sizeof(int));

		enviar_paquete(paquete_km, conexion_kernel_memory);

		eliminar_paquete(paquete_km);
		break;
	}
	case DESALOJO_POR_COMPACTACION:
	{
		// 1. Limpiamos el socket recibiendo el paquete (CPU te manda el PID adentro)
		t_list *paquete = recibir_paquete(conexion);
		list_destroy_and_destroy_elements(paquete, free);

		// 2. Desvinculamos al proceso de la butaca de la CPU
		t_proceso *proceso_desalojado = liberar_cpu_y_obtener_proceso(id_cpu);

		proceso_desalojado->estado = READY;
		log_info(logger, "## (%d) Pasa del estado EXEC al estado READY", proceso_desalojado->pid);

		// 3. ATENCIÓN: Van al PRINCIPIO de la cola de READY
		// Mandamos al proceso al enrutador con el flag en TRUE para que se cuele primero
		encolar_en_ready(proceso_desalojado, true);

		// 4. ¡Habilitamos la CPU para el próximo cliente y destrabamos el hilo de compactación!
		sem_post(&sem_cpus_libres);

		break;
	}
	default:
		log_warning(logger, "El Kernel recibió la instrucción %d que no es una Syscall. Ignorando.", syscall);
		break;
	}
}

void destruir_proceso(void *elemento)
{
	t_proceso *proc = (t_proceso *)elemento;
	free(proc->path); // Liberamos el string
	if (proc->texto_pendiente != NULL)
	{
		free(proc->texto_pendiente);
		proc->texto_pendiente = NULL;
	}
	if (proc->tiene_escritura_pendiente && proc->texto_pendiente != NULL) {
		free(proc->texto_pendiente);
		proc->texto_pendiente = NULL;
	}
	free(proc);		  // Liberamos el struct
}

void finalizar_proceso_por_bsod(t_proceso *p)
{
	if (p == NULL)
	{
		return;
	}
	p->estado = ESTADO_EXIT;
	log_info(logger, "## (%d) finalizó su ejecución con motivo de BSOD", p->pid);

	// Avisar a Kernel Memory
	t_paquete *paquete_fin = crear_paquete(FINALIZAR_PROCESO);
	int pid = p->pid;
	agregar_a_paquete(paquete_fin, &pid, sizeof(int));
	
	pthread_mutex_lock(&mutex_conexion_memory);
	enviar_paquete(paquete_fin, conexion_kernel_memory);
	pthread_mutex_unlock(&mutex_conexion_memory);
	
	eliminar_paquete(paquete_fin);

	// Remover de lista_procesos
	pthread_mutex_lock(&mutex_lista_procesos);
	remover_proceso_de_lista_por_pid(lista_procesos, p->pid);
	pthread_mutex_unlock(&mutex_lista_procesos);

	// Destruir PCB
	destruir_proceso(p);
}

void *escuchar_kernel_memory(void *arg)
{
	log_debug(logger, "Hilo de escucha de Kernel Memory iniciado");

	while (1)
	{
		int cod_op = recibir_operacion(conexion_kernel_memory);
		t_list *paquete;

		switch (cod_op)
		{
		case RESPUESTA_CREAR_PROCESO:
		{
			paquete = recibir_paquete(conexion_kernel_memory);
			sem_post(&sem_respuesta_crear_proceso);
			list_destroy_and_destroy_elements(paquete, free);

			break;
		}

		case MEMORIA_CORRUPTA:
		{
			bsod_en_curso = true;
			log_error(logger, "¡Catástrofe! Kernel Memory reportó corrupción de memoria (BSOD)");

			t_list *aux_list = list_create();

			  		// 1. Procesos en NEW (Como es t_queue, lo vaciamos popeando)
  		pthread_mutex_lock(&mutex_estado_new);
  		while (!queue_is_empty(estado_new))
  		{
  			t_proceso *p = queue_pop(estado_new);
  			finalizar_proceso_por_bsod(p);
  		}
  		pthread_mutex_unlock(&mutex_estado_new);

  		// 2. Ready / CMN
  		pthread_mutex_lock(&mutex_estado_ready);
  		if (strcmp(algoritmo_planificacion, "CMN") == 0)
  		{
  			for (int i = 0; i < cantidad_colas_cmn; i++)
  			{
  				while (!list_is_empty(colas_cmn[i]))
  				{
  					t_proceso *p = list_remove(colas_cmn[i], 0);
  					finalizar_proceso_por_bsod(p);
  				}
  			}
  		}
  		else
  		{
  			while (!list_is_empty(estado_ready))
  			{
  				t_proceso *p = list_remove(estado_ready, 0);
  				finalizar_proceso_por_bsod(p);
  			}
  		}
  		pthread_mutex_unlock(&mutex_estado_ready);

  		// 3. Procesos en EXEC (Alojados en las CPUs) - Se les envía interrupción por BSOD
  		pthread_mutex_lock(&mutex_lista_cpu);
  		for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
  		{
  			conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
  			if (cpu->ocupada && cpu->proceso_actual != NULL)
  			{
  				t_paquete *paquete_int = crear_paquete(INTERRUPCION);
  				int pid = cpu->proceso_actual->pid;
  				agregar_a_paquete(paquete_int, &pid, sizeof(int));
  				
  				op_code motivo = (op_code)BSOD;
  				agregar_a_paquete(paquete_int, &motivo, sizeof(op_code));
  				
  				enviar_paquete(paquete_int, cpu->conexion_int);
  				eliminar_paquete(paquete_int);
  			}
  		}
  		pthread_mutex_unlock(&mutex_lista_cpu);

  		// 4. Procesos en BLOCK
  		pthread_mutex_lock(&mutex_estado_block);
  		while (!list_is_empty(estado_block))
  		{
  			t_proceso *p = list_remove(estado_block, 0);
  			finalizar_proceso_por_bsod(p);
  		}
  		pthread_mutex_unlock(&mutex_estado_block);

  		// 5. Procesos en SUSP_BLOCK
  		pthread_mutex_lock(&mutex_estado_susp_block);
  		while (!list_is_empty(estado_susp_block))
  		{
  			t_proceso *p = list_remove(estado_susp_block, 0);
  			finalizar_proceso_por_bsod(p);
  		}
  		pthread_mutex_unlock(&mutex_estado_susp_block);

  		// 6. Procesos en SUSP_READY
  		pthread_mutex_lock(&mutex_estado_susp_ready);
  		while (!list_is_empty(estado_susp_ready))
  		{
  			t_proceso *p = list_remove(estado_susp_ready, 0);
  			finalizar_proceso_por_bsod(p);
  		}
  		pthread_mutex_unlock(&mutex_estado_susp_ready);

  		// Esperamos a que todas las CPUs que estaban ocupadas se vacíen
  		int cpus_ocupadas = 1;
  		while (cpus_ocupadas > 0)
  		{
  			cpus_ocupadas = 0;
  			pthread_mutex_lock(&mutex_lista_cpu);
  			for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
  			{
  				conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
  				if (cpu->ocupada && cpu->proceso_actual != NULL)
  				{
  					cpus_ocupadas++;
  				}
  			}
  			pthread_mutex_unlock(&mutex_lista_cpu);
  			if (cpus_ocupadas > 0)
  			{
  				usleep(10000); // 10ms
  			}
  		}

  		log_error(logger, "Apagando Kernel Scheduler por BSOD...");
  		exit(EXIT_FAILURE);

			break;
		}

		// Codigo nuevo
		case PETICION_COMPACTACION:
		{

			log_debug(logger, "Compactación solicitada por Kernel Memory. Iniciando protocolo de desalojo...");
			compactacion_en_curso = true; // Frenamos al PCP para que no mande procesos nuevos

			pthread_t hilo_comp;
			pthread_create(&hilo_comp, NULL, hilo_esperar_cpus_y_compactar, NULL);
			pthread_detach(hilo_comp);
			break;
		}

			// case PETICION_COMPACTACION:
			// {
			// 	log_info(logger, "Compactación solicitada por Kernel Memory. Iniciando protocolo de desalojo...");
			// 	compactacion_en_curso = true; // Frenamos al PCP

			// 	// 1. Mandamos el paquete de interrupción a todas las CPUs ocupadas
			// 	pthread_mutex_lock(&mutex_lista_cpu);
			// 	for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
			// 	{
			// 		conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
			// 		if (cpu->ocupada && cpu->proceso_actual != NULL)
			// 		{
			// 			t_paquete *paquete_int = crear_paquete(INTERRUPCION);

			// 			// Orden que espera tu CPU: [PID] -> [MOTIVO]
			// 			agregar_a_paquete(paquete_int, &(cpu->proceso_actual->pid), sizeof(int));

			// 			op_code motivo = DESALOJO_COMPACTACION;
			// 			agregar_a_paquete(paquete_int, &motivo, sizeof(op_code));

			// 			enviar_paquete(paquete_int, cpu->conexion_int); // Asumo que guardás el socket de interrupciones acá
			// 			eliminar_paquete(paquete_int);
			// 		}
			// 	}
			// 	pthread_mutex_unlock(&mutex_lista_cpu);

			// 	// 2. Esperamos a que todas las CPUs se vacíen
			// 	/*int total_cpus = list_size(lista_conexiones_cpu);
			// 	int cpus_libres_actuales;
			// 	do
			// 	{
			// 		sem_getvalue(&sem_cpus_libres, &cpus_libres_actuales);
			// 		if (cpus_libres_actuales < total_cpus)
			// 		{
			// 			usleep(10000);
			// 		}
			// 	} while (cpus_libres_actuales < total_cpus);

			// 	log_info(logger, "Todas las CPUs vaciadas. Dando luz verde a Kernel Memory para compactar.");

			// 	// 3. Le damos el OK a Kernel Memory para que proceda
			// 	t_paquete *paquete_ok = crear_paquete(EJECUTAR_COMPACTACION);
			// 	enviar_paquete(paquete_ok, conexion_kernel_memory);
			// 	eliminar_paquete(paquete_ok);
			// 	*/

			// 	// 2 y 3. Delegamos la espera de CPUs y el envío del OK a un hilo independiente
			// 	pthread_t hilo_comp;
			// 	pthread_create(&hilo_comp, NULL, hilo_esperar_cpus_y_compactar, NULL);
			// 	pthread_detach(hilo_comp);

			// 	break;
			// }

		case FIN_COMPACTACION:
		{

			log_info(logger, "## Fin de compactación");
			compactacion_en_curso = false; // Destrabamos al PCP

			// Como la memoria se reorganizó, disparamos el rescate de procesos suspendidos
			evaluar_des_suspension();
			break;
		}
			/*	case OK_ESPACIO_MEMORIA:
				{
					// Recibimos la confirmación con el PID que logró entrar
					t_list *paquete = recibir_paquete(conexion_kernel_memory);
					int pid_aprobado = *(int *)list_get(paquete, 0);
					list_destroy_and_destroy_elements(paquete, free);

					t_proceso *p = NULL;

					// Lo buscamos y lo sacamos de la lista de suspendidos
					pthread_mutex_lock(&mutex_estado_susp_ready);
					for (int i = 0; i < list_size(estado_susp_ready); i++)
					{
						t_proceso *proc_temp = list_get(estado_susp_ready, i);
						if (proc_temp->pid == pid_aprobado)
						{
							p = list_remove(estado_susp_ready, i);
							break;
						}
					}
					pthread_mutex_unlock(&mutex_estado_susp_ready);

					// Si lo encontramos, lo pasamos a READY
					if (p != NULL)
					{
						p->estado = READY;
						log_info(logger, "## (%d) Pasa del estado SUSP_READY al estado READY", p->pid);

						pthread_mutex_lock(&mutex_estado_ready);
						list_add(estado_ready, p);
						pthread_mutex_unlock(&mutex_estado_ready);

						sem_post(&sem_ready); // Despertamos al PCP
					}

					evaluar_des_suspension();
					break;
				}
				case ERROR_OUT_OF_MEMORY:
				{
					t_list *paquete = recibir_paquete(conexion_kernel_memory);
					list_destroy_and_destroy_elements(paquete, free);

					// El proceso actual no entra (ya sea por falta total de RAM o por fragmentación).
					// Como no podemos compactar por un proceso suspendido, simplemente lo ignoramos por ahora
					// e incrementamos el índice para intentar con el siguiente proceso de la lista.
					indice_des_suspension++;
					evaluar_des_suspension();
					break;
				} */
		case OK_DES_SUSPENCION:
		{
			// 1. Recibimos el paquete de confirmación y extraemos el PID aprobado
			t_list *paquete = recibir_paquete(conexion_kernel_memory);
			int pid_aprobado = *(int *)list_get(paquete, 0);
			list_destroy_and_destroy_elements(paquete, free);

			t_proceso *p = NULL;

			// 2. Buscamos el proceso por su PID en la cola de SUSP_READY para sacarlo
			pthread_mutex_lock(&mutex_estado_susp_ready);
			for (int i = 0; i < list_size(estado_susp_ready); i++)
			{
				t_proceso *proc_temp = list_get(estado_susp_ready, i);
				if (proc_temp->pid == pid_aprobado)
				{
					p = list_remove(estado_susp_ready, i);
					break;
				}
			}
			pthread_mutex_unlock(&mutex_estado_susp_ready);

			// 3. Si se extrajo correctamente
			if (p != NULL)
			{
				if (p->tiene_escritura_pendiente)
				{
					p->estado = BLOCK;
					log_info(logger, "## (%d) Pasa del estado SUSP_READY al estado BLOCK", p->pid);

					pthread_mutex_lock(&mutex_estado_block);
					list_add(estado_block, p);
					pthread_mutex_unlock(&mutex_estado_block);

					log_debug(logger, "## (%d) Enviando escritura postergada de STDIN a Kernel Memory.", p->pid);

					// Mandamos la escritura a Kernel Memory
					t_paquete *paquete_km = crear_paquete(SOLICITUD_ESCRITURA_MEMORIA);
					agregar_a_paquete(paquete_km, &(p->pid), sizeof(int));
					agregar_a_paquete(paquete_km, &(p->dir_logica_pendiente), sizeof(int));
					agregar_a_paquete(paquete_km, &(p->tam_pendiente), sizeof(int));
					agregar_a_paquete(paquete_km, p->texto_pendiente, p->tam_pendiente);

					enviar_paquete(paquete_km, conexion_kernel_memory);
					eliminar_paquete(paquete_km);

					// Limpiamos los campos de la escritura pendiente
					p->tiene_escritura_pendiente = false;
					free(p->texto_pendiente);
					p->texto_pendiente = NULL;
				}
				else
				{
					p->estado = READY;
					log_info(logger, "## (%d) Pasa del estado SUSP_READY al estado READY", p->pid);

					// Mandamos al proceso al enrutador (él se encarga del mutex y de sem_ready)
					encolar_en_ready(p, false);
				}
			}

			// Volvemos a evaluar la cola sin incrementar el índice ya que el elemento fue removido
			evaluar_des_suspension();
			break;
		}

		case ERROR_DES_SUSPENCION:
		{
			// 1. Limpiamos el socket recibiendo el paquete
			t_list *paquete = recibir_paquete(conexion_kernel_memory);
			list_destroy_and_destroy_elements(paquete, free);

			// 2. Como no entró en memoria, avanzamos el marcapáginas para evaluar al siguiente
			indice_des_suspension++;

			// 3. Continuamos con el ciclo de evaluación
			evaluar_des_suspension();
			break;
		}

		case OK_MEM_ALLOC:
		case CONFIRMACION_MEM_FREE:
		{
			// 1. Extraemos el PID que KM nos devuelve
			t_list *paquete = recibir_paquete(conexion_kernel_memory);
			int pid_aprobado = *(int *)list_get(paquete, 0);
			list_destroy_and_destroy_elements(paquete, free);

			int conexion_cpu_retenida = -1;

			// 2. Buscamos qué socket de CPU tiene secuestrado a este PID
			pthread_mutex_lock(&mutex_lista_cpu);
			for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
			{
				conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
				if (cpu->ocupada && cpu->proceso_actual != NULL && cpu->proceso_actual->pid == pid_aprobado)
				{
					conexion_cpu_retenida = cpu->conexion;
					break; // Encontramos la CPU, cortamos la búsqueda
				}
			}
			pthread_mutex_unlock(&mutex_lista_cpu);

			// 3. Puenteamos al PCP y le mandamos EJECUTAR_PROCESO directo a esa CPU
			if (conexion_cpu_retenida != -1)
			{
				log_debug(logger, "Syscall de memoria (Alloc/Free) finalizada para PID %d. Reanudando ejecución...", pid_aprobado);
				pthread_mutex_lock(&mutex_lista_cpu);
				for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
				{
					conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
					if (cpu->conexion == conexion_cpu_retenida)
					{
						cpu->esperando_respuesta_memoria = false;
						break;
					}
				}
				pthread_mutex_unlock(&mutex_lista_cpu);

				t_paquete *paquete_ejecutar = crear_paquete(EJECUTAR_PROCESO);
				int chequea_interrupcion = 1;

				// La CPU espera recibir el PID a ejecutar
				agregar_a_paquete(paquete_ejecutar, &pid_aprobado, sizeof(int));
				agregar_a_paquete(paquete_ejecutar, &chequea_interrupcion, sizeof(int)); // le mando a cpu que tiene que chequear interrupcion

				enviar_paquete(paquete_ejecutar, conexion_cpu_retenida);
				eliminar_paquete(paquete_ejecutar);
			}
			else
			{
				log_error(logger, "Se recibió confirmación de memoria para PID %d pero no está en ninguna CPU.", pid_aprobado);
			}

			// 4. NUEVO: Si la operación fue liberar memoria, verificamos si entra algún suspendido [cite: 111]
			if (cod_op == CONFIRMACION_MEM_FREE)
			{
				pthread_mutex_lock(&mutex_estado_susp_ready);
				indice_des_suspension = 0;
				pthread_mutex_unlock(&mutex_estado_susp_ready);

				evaluar_des_suspension();
			}

			break;
		}
		case ERROR_MEM_ALLOC:
		{
			// 1. Extraemos el PID que falló
			t_list *paquete = recibir_paquete(conexion_kernel_memory);
			int pid_error = *(int *)list_get(paquete, 0);
			list_destroy_and_destroy_elements(paquete, free);

			int id_cpu_retenida = -1;
			t_proceso *proceso_a_finalizar = NULL;

			// 2. Buscamos concurrentemente qué CPU tiene secuestrado a este PID
			pthread_mutex_lock(&mutex_lista_cpu);
			for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
			{
				conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
				if (cpu->ocupada && cpu->proceso_actual != NULL && cpu->proceso_actual->pid == pid_error)
				{
					id_cpu_retenida = cpu->id;
					break;
				}
			}
			pthread_mutex_unlock(&mutex_lista_cpu);

			if (id_cpu_retenida != -1)
			{
				pthread_mutex_lock(&mutex_lista_cpu);
				for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
				{
					conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
					if (cpu->id == id_cpu_retenida)
					{
						cpu->esperando_respuesta_memoria = false;
						break;
					}
				}
				pthread_mutex_unlock(&mutex_lista_cpu);
				// 3. Desvinculamos el proceso de la CPU usando tu función segura
				proceso_a_finalizar = liberar_cpu_y_obtener_proceso(id_cpu_retenida);

				// 4. ¡Campanazo! Le avisamos al PCP que hay una CPU libre para que mande al siguiente
				sem_post(&sem_cpus_libres);

				// 5. Lo mandamos a EXIT y tiramos los logs obligatorios de la cátedra [cite: 160, 169]
				proceso_a_finalizar->estado = ESTADO_EXIT;
				log_info(logger, "## (%d) Pasa del estado EXEC al estado EXIT", proceso_a_finalizar->pid);
				log_info(logger, "## (%d) finalizó su ejecución con motivo de OUT_OF_MEMORY", proceso_a_finalizar->pid);

				// 6. ¡Súper Importante! Hay que avisarle a Memoria que destruya las estructuras de este PID [cite: 232]
				t_paquete *paquete_fin = crear_paquete(FINALIZAR_PROCESO); // O el opcode que uses para esto
				agregar_a_paquete(paquete_fin, &pid_error, sizeof(int));

				enviar_paquete(paquete_fin, conexion_kernel_memory);

				eliminar_paquete(paquete_fin);

				pthread_mutex_lock(&mutex_lista_procesos);
				remover_proceso_de_lista_por_pid(lista_procesos, proceso_a_finalizar->pid);
				pthread_mutex_unlock(&mutex_lista_procesos);

				destruir_proceso(proceso_a_finalizar);
			}
			else
			{
				log_error(logger, "Catástrofe: Llegó un ERROR_MEM_ALLOC para el PID %d pero no está en ninguna CPU.", pid_error);
			}
			break;
		}
		case RESPUESTA_LECTURA_MEMORIA: // Viene como respuesta a la petición del STDOUT
		{
			t_list *paquete = recibir_paquete(conexion_kernel_memory);
			int pid_lectura = *(int *)list_get(paquete, 0);
			char *bytes_ram = (char *)list_get(paquete, 1);

			t_proceso *proc = NULL;

			// 1. Búsqueda en BLOCK
			pthread_mutex_lock(&mutex_estado_block);
			for (int i = 0; i < list_size(estado_block); i++)
			{
				t_proceso *p_temp = list_get(estado_block, i);
				if (p_temp->pid == pid_lectura)
				{
					proc = p_temp;
					break;
				}
			}
			pthread_mutex_unlock(&mutex_estado_block);

			// 2. Búsqueda en SUSP_BLOCK (si no se encontró en BLOCK)
			if (proc == NULL)
			{
				pthread_mutex_lock(&mutex_estado_susp_block);
				for (int i = 0; i < list_size(estado_susp_block); i++)
				{
					t_proceso *p_temp = list_get(estado_susp_block, i);
					if (p_temp->pid == pid_lectura)
					{
						proc = p_temp;
						break;
					}
				}
				pthread_mutex_unlock(&mutex_estado_susp_block);
			}

			// 3. Procesamiento y creación de la petición IO
			if (proc != NULL)
			{
				int tam_bytes = proc->tamanio_io_pendiente;

				// Alocamos memoria exacta + 1 para el terminador nulo y limpiar la basura
				char *texto_leido = malloc(tam_bytes + 1);
				memcpy(texto_leido, bytes_ram, tam_bytes);
				texto_leido[tam_bytes] = '\0';

				t_peticion_io *peticion = malloc(sizeof(t_peticion_io));
				peticion->proceso = proc;
				peticion->operacion = STDOUT;
				peticion->texto_a_imprimir = texto_leido;

				peticion->nombre_interfaz = NULL;

				mandar_o_encolar_io(peticion);
			}

			list_destroy_and_destroy_elements(paquete, free);
			break;
		}
		case CONFIRMACION_ESCRITURA:
		{
			t_list *paquete = recibir_paquete(conexion_kernel_memory);

			int pid_escritura = *(int *)list_get(paquete, 0);
			bool escritura_ok = *(bool *)list_get(paquete, 1);

			list_destroy_and_destroy_elements(paquete, free);

			if (!escritura_ok)
			{
				log_error(logger, "Kernel Memory reportó un error al escribir el STDIN del PID: %d", pid_escritura);
				// Si la cátedra te pide abortar el proceso por SegFault, acá deberías mandarlo a EXIT.
				// Por ahora lo logueamos.
			}

			t_proceso *proc = NULL;

			pthread_mutex_lock(&mutex_estado_block);
			for (int i = 0; i < list_size(estado_block); i++)
			{
				t_proceso *p_temp = list_get(estado_block, i);
				if (p_temp->pid == pid_escritura)
				{
					proc = p_temp;
					break;
				}
			}
			pthread_mutex_unlock(&mutex_estado_block);

			if (proc == NULL)
			{
				pthread_mutex_lock(&mutex_estado_susp_block);
				for (int i = 0; i < list_size(estado_susp_block); i++)
				{
					t_proceso *p_temp = list_get(estado_susp_block, i);
					if (p_temp->pid == pid_escritura)
					{
						proc = p_temp;
						break;
					}
				}
				pthread_mutex_unlock(&mutex_estado_susp_block);
			}

			// Memoria ya guardó el texto tipeado por teclado. Despertamos al proceso.
			if (proc != NULL)
			{
				gestionar_fin_de_io(proc);
			}
			break;
		}
		case AUMENTO_MEMORIA:
		{

			log_debug(logger, "Nuevo Memory Stick detectado. Evaluando procesos suspendidos...");

			pthread_mutex_lock(&mutex_estado_susp_ready);
			indice_des_suspension = 0; // Reiniciamos el marcapáginas
			pthread_mutex_unlock(&mutex_estado_susp_ready);

			evaluar_des_suspension();
			break;
		}
		case -1:
		{
			log_error(logger, "Kernel Memory se desconectó trágicamente.");
			return NULL; // Se apaga el hilo
		}
		default:
			log_warning(logger, "Operacion desconocida recibida de Kernel Memory: %d", cod_op);
			break;
		}
	}
	return NULL;
}

void *hilo_esperar_cpus_y_compactar(void *arg)
{
	pthread_mutex_lock(&mutex_lista_cpu);
	for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
	{
		conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);

		// Si está ocupada pero NO está retenida por Syscall, significa que está ejecutando código
		if (cpu->ocupada && cpu->proceso_actual != NULL && !cpu->esperando_respuesta_memoria)
		{
			t_paquete *paquete_int = crear_paquete(INTERRUPCION);
			agregar_a_paquete(paquete_int, &(cpu->proceso_actual->pid), sizeof(int));
			op_code motivo = DESALOJO_COMPACTACION;
			agregar_a_paquete(paquete_int, &motivo, sizeof(op_code));

			enviar_paquete(paquete_int, cpu->conexion_int);
			eliminar_paquete(paquete_int);
		}
	}
	pthread_mutex_unlock(&mutex_lista_cpu);

	// 2. Espera activa segura: verificamos que ninguna CPU quede ejecutando código
	bool todas_seguras = false;
	while (!todas_seguras)
	{
		todas_seguras = true;
		pthread_mutex_lock(&mutex_lista_cpu);
		for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
		{
			conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);

			// Si hay alguna CPU ocupada que NO está retenida, seguimos esperando
			if (cpu->ocupada && !cpu->esperando_respuesta_memoria)
			{
				todas_seguras = false;
				break;
			}
		}
		pthread_mutex_unlock(&mutex_lista_cpu);
	}

	log_info(logger, "## Inicio de compactación");

	int op_code = EJECUTAR_COMPACTACION;
	send(conexion_kernel_memory, &op_code, sizeof(int), 0);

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
			// Si la CPU que se desconectó estaba libre, bajamos el contador
			if (cpu_actual->ocupada == false)
			{
				sem_trywait(&sem_cpus_libres);
			}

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

	enviar_paquete(paquete_km, conexion_kernel_memory);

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

// Agregamos int *conexion_int a los parámetros
int obtener_y_ocupar_cpu(int *id_cpu, int *conexion_int, t_proceso *proceso)
{
	int socket_dispatch = -1;
	pthread_mutex_lock(&mutex_lista_cpu);
	for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
	{
		conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
		if (!cpu->ocupada)
		{
			cpu->ocupada = true;
			cpu->proceso_actual = proceso;
			*id_cpu = cpu->id;
			*conexion_int = cpu->conexion_int;
			socket_dispatch = cpu->conexion;
			break;
		}
	}
	pthread_mutex_unlock(&mutex_lista_cpu);
	return socket_dispatch;
}

t_proceso *obtener_siguiente_proceso_ready()
{
	t_proceso *proceso_elegido = NULL;

	pthread_mutex_lock(&mutex_estado_ready);

	if (strcmp(algoritmo_planificacion, "FIFO") == 0 || strcmp(algoritmo_planificacion, "RR") == 0)
	{
		// Para FIFO y RR, usamos una única lista y sacamos el primero que llegó
		proceso_elegido = list_remove(estado_ready, 0);
	}
	else if (strcmp(algoritmo_planificacion, "CMN") == 0)
	{
		// Barrido estricto: la cola 0 es la de mayor jerarquía
		for (int i = 0; i < cantidad_colas_cmn; i++)
		{
			if (!list_is_empty(colas_cmn[i]))
			{
				proceso_elegido = list_remove(colas_cmn[i], 0);
				break; // Encontramos al más prioritario, cortamos la búsqueda
			}
		}
	}

	pthread_mutex_unlock(&mutex_estado_ready);

	return proceso_elegido;
}

t_proceso *liberar_cpu_y_obtener_proceso(int id_cpu)
{
	t_proceso *proceso_retornado = NULL;

	pthread_mutex_lock(&mutex_lista_cpu);
	for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
	{
		conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
		if (cpu->id == id_cpu)
		{
			cpu->ocupada = false;
			proceso_retornado = cpu->proceso_actual;
			cpu->proceso_actual = NULL; // Limpiamos la silla
			break;
		}
	}
	pthread_mutex_unlock(&mutex_lista_cpu);

	return proceso_retornado;
}

void *hilo_cronometro_rr(void *args)
{
	t_args_quantum *arg = (t_args_quantum *)args;

	usleep(quantum_rr * 1000);

	bool sigue_corriendo = false;

	pthread_mutex_lock(&mutex_lista_cpu);
	for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
	{
		conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);

		// Buscamos nuestra CPU específica
		if (cpu->id == arg->id_cpu && cpu->ocupada == true && cpu->proceso_actual != NULL)
		{
			// Verificamos si el que está sentado es el mismo PID que mandamos a correr
			if (cpu->proceso_actual->pid == arg->pid_esperado)
			{
				sigue_corriendo = true;
			}
		}
	}
	pthread_mutex_unlock(&mutex_lista_cpu);

	// 3. Si sigue corriendo en ESA CPU, lo interrumpimos
	if (sigue_corriendo)
	{

		// aca hago signal
		log_debug(logger, "Terminó el Quantum. Enviando INTERRUPCION a CPU %d (PID: %d)", arg->id_cpu, arg->pid_esperado);

		t_paquete *paquete_int = crear_paquete(INTERRUPCION);

		// A. Le mandamos a la CPU a qué PID va dirigida la interrupción
		agregar_a_paquete(paquete_int, &(arg->pid_esperado), sizeof(int));

		// B. Le mandamos el MOTIVO de la interrupción (Nuevo acuerdo con CPU)
		op_code motivo = FIN_QUANTUM;
		agregar_a_paquete(paquete_int, &motivo, sizeof(op_code));

		enviar_paquete(paquete_int, arg->conexion_int);
		eliminar_paquete(paquete_int);
	}

	// Limpiamos la memoria de la cajita que hicimos con malloc y morimos en paz
	free(arg);
	return NULL;
}

void registrar_nuevo_io(int socket, t_tipo_io tipo)
{
	conexion_io *nuevo_io = malloc(sizeof(conexion_io));
	nuevo_io->conexion = socket;
	nuevo_io->tipo = tipo;
	nuevo_io->ocupada = false;
	nuevo_io->peticion_actual = NULL;
	nuevo_io->cola_peticiones = queue_create(); // ¡Nace la cola del dispositivo!

	pthread_mutex_lock(&mutex_lista_io);
	list_add(lista_conexiones_io, nuevo_io);
	pthread_mutex_unlock(&mutex_lista_io);

	log_debug(logger, "Módulo IO conectado y registrado exitosamente. Tipo: %d", tipo);
}
void recibir_respuestas_io(int socket)
{
	while (1)
	{
		int operacion_vuelta = recibir_operacion(socket);

		if (operacion_vuelta == -1)
		{
			log_error(logger, "El Módulo IO se desconectó.");
			break;
		}

		// BUSCAMOS A QUÉ IO CORRESPONDE ESTE SOCKET
		pthread_mutex_lock(&mutex_lista_io);
		conexion_io *io_actual = NULL;
		for (int i = 0; i < list_size(lista_conexiones_io); i++)
		{
			conexion_io *io = list_get(lista_conexiones_io, i);
			if (io->conexion == socket)
			{
				io_actual = io;
				break;
			}
		}

		// Si por algún motivo no hay petición actual o no se encontró el IO, evitamos el SegFault
		if (io_actual == NULL || io_actual->peticion_actual == NULL)
		{
			pthread_mutex_unlock(&mutex_lista_io);
			continue;
		}

		// Rescatamos los datos que guardamos en la orden de trabajo antes de mandarla
		t_proceso *proceso_trabajando = io_actual->peticion_actual->proceso;

		switch (operacion_vuelta)
		{
		case T_SLEEP:
		{
			t_list *paquete_respuesta = recibir_paquete(socket);
			list_destroy_and_destroy_elements(paquete_respuesta, free);

			gestionar_fin_de_io(proceso_trabajando);

			free(io_actual->peticion_actual);

			despachar_siguiente_peticion_io(io_actual);
			break;
		}

		case T_STDIN:
		{
			t_list *paquete_respuesta = recibir_paquete(socket);
			char *texto_leido = (char *)list_get(paquete_respuesta, 1);

			// 1. Rescatamos la dirección lógica y el tamaño de nuestra orden de trabajo
			int dir_logica = io_actual->peticion_actual->direccion_logica;
			int tam_a_escribir = io_actual->peticion_actual->tamanio;

			// 2. Evaluamos si el proceso está en SUSP_BLOCK
			pthread_mutex_lock(&mutex_estado_block);
			pthread_mutex_lock(&mutex_estado_susp_block);
			bool esta_suspendido = (proceso_trabajando->estado == SUSP_BLOCK);
			pthread_mutex_unlock(&mutex_estado_susp_block);
			pthread_mutex_unlock(&mutex_estado_block);

			if (esta_suspendido)
			{
				// Guardamos el texto temporalmente en el PCB del proceso
				proceso_trabajando->tiene_escritura_pendiente = true;
				proceso_trabajando->dir_logica_pendiente = dir_logica;
				proceso_trabajando->tam_pendiente = tam_a_escribir;
				proceso_trabajando->texto_pendiente = string_duplicate(texto_leido);

				log_debug(logger, "## (%d) Proceso suspendido (SUSP_BLOCK). Se posterga la escritura de STDIN.", proceso_trabajando->pid);

				// Llamamos a gestionar_fin_de_io para que pase a SUSP_READY normalmente
				gestionar_fin_de_io(proceso_trabajando);
			}
			else
			{
				// Proceso está en BLOCK (no suspendido). Le pedimos a Kernel Memory que escriba el texto inmediatamente.
				t_paquete *paquete_km = crear_paquete(SOLICITUD_ESCRITURA_MEMORIA);
				agregar_a_paquete(paquete_km, &(proceso_trabajando->pid), sizeof(int));
				agregar_a_paquete(paquete_km, &dir_logica, sizeof(int));
				agregar_a_paquete(paquete_km, &tam_a_escribir, sizeof(int));
				agregar_a_paquete(paquete_km, texto_leido, tam_a_escribir);

				enviar_paquete(paquete_km, conexion_kernel_memory);
				eliminar_paquete(paquete_km);

				log_debug(logger, "## (%d) Proceso activo (BLOCK). Se envía escritura de STDIN a Kernel Memory inmediatamente.", proceso_trabajando->pid);
			}

			// 3. Rompemos la orden de trabajo de IO terminada
			free(io_actual->peticion_actual);

			// 4. ¡Liberamos el T_STDIN para que siga pidiendo datos por teclado para otros procesos!
			despachar_siguiente_peticion_io(io_actual);

			list_destroy_and_destroy_elements(paquete_respuesta, free);
			break;
		}

		case T_STDOUT:
		{
			t_list *paquete_respuesta = recibir_paquete(socket);
			list_destroy_and_destroy_elements(paquete_respuesta, free);

			log_debug(logger, "El Módulo IO terminó de imprimir el STDOUT del PID: %d", proceso_trabajando->pid);

			gestionar_fin_de_io(proceso_trabajando);

			free(io_actual->peticion_actual);

			despachar_siguiente_peticion_io(io_actual);
			break;
		}
		}
		pthread_mutex_unlock(&mutex_lista_io);
	}
}

void mandar_o_encolar_io(t_peticion_io *nueva_peticion)
{
	conexion_io *io_destino = NULL;

	// 1. Buscamos el dispositivo que coincida con el tipo que necesitamos
	pthread_mutex_lock(&mutex_lista_io);
	for (int i = 0; i < list_size(lista_conexiones_io); i++)
	{
		conexion_io *io = list_get(lista_conexiones_io, i);
		// Hacemos el match entre el op_code de la petición y el tipo de IO
		if (((int)nueva_peticion->operacion == SLEEP && io->tipo == T_SLEEP) ||
			((int)nueva_peticion->operacion == STDIN && io->tipo == T_STDIN) ||
			((int)nueva_peticion->operacion == STDOUT && io->tipo == T_STDOUT))
		{
			io_destino = io;
			break;
		}
	}
	pthread_mutex_unlock(&mutex_lista_io);

	if (io_destino == NULL)
	{
		log_error(logger, "¡Catástrofe! No hay un Módulo IO conectado para esta operación.");
		// Acá a futuro podrías matar al proceso si pide un IO que no existe
		return;
	}

	// 2. Lógica de encolado
	if (io_destino->ocupada)
	{
		// Está ocupado. A la fila.
		queue_push(io_destino->cola_peticiones, nueva_peticion);
		log_debug(logger, "IO Ocupado. Proceso PID %d a la cola de espera del IO", nueva_peticion->proceso->pid);
	}
	else
	{
		// Está libre. Se lo encajamos directo.
		io_destino->ocupada = true;
		io_destino->peticion_actual = nueva_peticion;

		t_paquete *paquete_io = crear_paquete(nueva_peticion->operacion);
		agregar_a_paquete(paquete_io, &(nueva_peticion->proceso->pid), sizeof(int));

		if ((int)nueva_peticion->operacion == SLEEP)
		{
			agregar_a_paquete(paquete_io, &(nueva_peticion->tiempo_sleep), sizeof(int));
		}
		else if ((int)nueva_peticion->operacion == STDIN)
		{
			agregar_a_paquete(paquete_io, &(nueva_peticion->tamanio), sizeof(int));
		}
		else if ((int)nueva_peticion->operacion == STDOUT)
		{
			// Sumamos 1 para enviar el caracter nulo '\0' y evitar basura en el Módulo IO
			int tamanio_texto = strlen(nueva_peticion->texto_a_imprimir) + 1;
			agregar_a_paquete(paquete_io, nueva_peticion->texto_a_imprimir, tamanio_texto);

			// Liberamos la memoria del texto ahora que ya está en el stream del paquete
			free(nueva_peticion->texto_a_imprimir);
		}

		enviar_paquete(paquete_io, io_destino->conexion);
		eliminar_paquete(paquete_io);

		log_debug(logger, "Petición enviada directo al Módulo IO (Socket %d)", io_destino->conexion);
	}
}

void despachar_siguiente_peticion_io(conexion_io *io)
{
	if (queue_is_empty(io->cola_peticiones))
	{
		// No hay nadie más esperando. Apagamos el cartel de ocupado.
		io->ocupada = false;
		io->peticion_actual = NULL;
	}
	else
	{
		// Hay gente. Sacamos al primero de la fila.
		t_peticion_io *siguiente = queue_pop(io->cola_peticiones);
		io->peticion_actual = siguiente;

		// Armamos el paquete y lo mandamos a trabajar
		t_paquete *paquete_io = crear_paquete(siguiente->operacion);
		agregar_a_paquete(paquete_io, &(siguiente->proceso->pid), sizeof(int));

		if ((int)siguiente->operacion == SLEEP)
		{
			agregar_a_paquete(paquete_io, &(siguiente->tiempo_sleep), sizeof(int));
		}
		else if ((int)siguiente->operacion == STDIN)
		{
			agregar_a_paquete(paquete_io, &(siguiente->tamanio), sizeof(int));
		}
		else if ((int)siguiente->operacion == STDOUT)
		{
			// Replicamos la misma lógica de STDOUT para el que sale de la cola
			int tamanio_texto = strlen(siguiente->texto_a_imprimir) + 1;
			agregar_a_paquete(paquete_io, siguiente->texto_a_imprimir, tamanio_texto);

			// Liberamos la memoria del texto
			free(siguiente->texto_a_imprimir);
		}

		enviar_paquete(paquete_io, io->conexion);
		eliminar_paquete(paquete_io);

		log_debug(logger, "Petición desencolada y enviada al Módulo IO (Socket %d) para PID %d", io->conexion, siguiente->proceso->pid);
	}
}

void *hilo_cronometro_suspension(void *args)
{
	t_args_suspension *arg = (t_args_suspension *)args;
	int pid_a_suspender = arg->pid;
	int id_bloqueo_esperado = arg->id_bloqueo_esperado;
	free(arg);

	usleep(suspension_timeout * 1000);

	pthread_mutex_lock(&mutex_estado_block);

	bool sigue_bloqueado = false;
	t_proceso *proceso_encontrado = NULL;
	int index_a_remover = -1;

	for (int i = 0; i < list_size(estado_block); i++)
	{
		t_proceso *p = list_get(estado_block, i);
		if (p->pid == pid_a_suspender)
		{
			sigue_bloqueado = true;
			proceso_encontrado = p;
			index_a_remover = i;
			break;
		}
	}

	if (sigue_bloqueado && proceso_encontrado->id_bloqueo == id_bloqueo_esperado)
	{
		pthread_mutex_lock(&mutex_estado_susp_block);
		list_remove(estado_block, index_a_remover);

		// Le cambiamos el estado y lo metemos en SUSP_BLOCK
		proceso_encontrado->estado = SUSP_BLOCK;
		proceso_encontrado->ticket_suspension = contador_suspensiones++;
		log_info(logger, "## (%d) Pasa del estado BLOCK al estado SUSP_BLOCK", pid_a_suspender);

		list_add(estado_susp_block, proceso_encontrado);
		pthread_mutex_unlock(&mutex_estado_susp_block);
		pthread_mutex_unlock(&mutex_estado_block);

		t_paquete *paquete_km = crear_paquete(SUSPENDER_PROCESO);
		agregar_a_paquete(paquete_km, &pid_a_suspender, sizeof(int));

		enviar_paquete(paquete_km, conexion_kernel_memory);

		eliminar_paquete(paquete_km);
	}
	else
	{
		// El proceso ya se fue por su cuenta a READY, no hacemos nada.
		pthread_mutex_unlock(&mutex_estado_block);
	}

	return NULL;
}

void remover_proceso_de_lista_por_pid(t_list *lista, int pid)
{
	for (int i = 0; i < list_size(lista); i++)
	{
		t_proceso *p = list_get(lista, i);
		if (p == NULL)
		{
			continue;
		}
		if (p->pid == pid)
		{
			list_remove(lista, i);
			break;
		}
	}
}

void gestionar_fin_de_io(t_proceso *proceso)
{
	pthread_mutex_lock(&mutex_estado_block);
	pthread_mutex_lock(&mutex_estado_susp_block);

	if (proceso->estado == BLOCK)
	{
		remover_proceso_de_lista_por_pid(estado_block, proceso->pid);

		proceso->estado = READY;

		log_info(logger, "## (%d) Pasa del estado BLOCK al estado READY", proceso->pid);
		log_info(logger, "## (%d) finalizó IO y pasa a READY", proceso->pid);

		pthread_mutex_unlock(&mutex_estado_susp_block);
		pthread_mutex_unlock(&mutex_estado_block);

		// Mandamos al proceso al enrutador (él se encarga del mutex y de sem_ready)
		encolar_en_ready(proceso, false);
	}
	else if (proceso->estado == SUSP_BLOCK)
	{
		remover_proceso_de_lista_por_pid(estado_susp_block, proceso->pid);

		proceso->estado = SUSP_READY;

		log_info(logger, "## (%d) Pasa del estado SUSP_BLOCK al estado SUSP_READY", proceso->pid);
		log_info(logger, "## (%d) finalizó IO y pasa a SUSP. READY", proceso->pid);

		pthread_mutex_unlock(&mutex_estado_susp_block);
		pthread_mutex_unlock(&mutex_estado_block);

		// Lo mandamos a la fila de los suspendidos que quieren volver
		pthread_mutex_lock(&mutex_estado_susp_ready);
		list_add(estado_susp_ready, proceso);

		// ¡EL ARREGLO VA ACÁ! Reiniciamos el índice de búsqueda para que evalúe desde el más prioritario
		indice_des_suspension = 0;
		pthread_mutex_unlock(&mutex_estado_susp_ready);

		// Le avisamos al sistema que hay un nuevo candidato para intentar traer a memoria
		// evaluar_des_suspension();
	}
	else
	{
		// Por si llega a pasar algo raro (ej: se finalizó por consola en el medio)
		pthread_mutex_unlock(&mutex_estado_susp_block);
		pthread_mutex_unlock(&mutex_estado_block);
	}
}

t_mutex *buscar_mutex_por_nombre(char *nombre)
{
	for (int i = 0; i < list_size(lista_mutex); i++)
	{
		t_mutex *m = list_get(lista_mutex, i);
		if (strcmp(m->nombre, nombre) == 0)
		{
			return m;
		}
	}
	return NULL;
}

bool mayor_prioridad(void *a, void *b)
{
	t_proceso *p1 = (t_proceso *)a;
	t_proceso *p2 = (t_proceso *)b;

	if (p1->prioridad == p2->prioridad)
	{
		return p1->ticket_suspension < p2->ticket_suspension;
	}
	return p1->prioridad < p2->prioridad;
}

void evaluar_des_suspension()
{
	pthread_mutex_lock(&mutex_estado_susp_ready);

	if (list_is_empty(estado_susp_ready) || indice_des_suspension >= list_size(estado_susp_ready))
	{
		indice_des_suspension = 0;
		pthread_mutex_unlock(&mutex_estado_susp_ready);
		return;
	}

	if (indice_des_suspension == 0)
	{
		list_sort(estado_susp_ready, mayor_prioridad);
	}

	t_proceso *p = list_get(estado_susp_ready, indice_des_suspension);
	int pid_a_evaluar = p->pid;

	pthread_mutex_unlock(&mutex_estado_susp_ready);

	t_paquete *paquete = crear_paquete(DES_SUSPENDER_PROCESO);
	agregar_a_paquete(paquete, &pid_a_evaluar, sizeof(int));

	enviar_paquete(paquete, conexion_kernel_memory);

	eliminar_paquete(paquete);
}

void terminar_proceso(int pid, int id_cpu, t_list *paquete)
{
	// Usamos el paquete que recibimos por parámetro, solo lo liberamos
	list_destroy_and_destroy_elements(paquete, free);

	// Liberamos la CPU
	t_proceso *proceso_terminado = liberar_cpu_y_obtener_proceso(id_cpu);

	// 3. Avisamos que hay una CPU libre de nuevo para el PCP
	sem_post(&sem_cpus_libres);

	// 4. Lógica de EXIT
	proceso_terminado->estado = ESTADO_EXIT;
	log_info(logger, "## (%d) Pasa del estado EXEC al estado EXIT", proceso_terminado->pid);
	log_info(logger, "## (%d) finalizó su ejecución con motivo de SUCCESS", proceso_terminado->pid);

	// Faltaría avisarle al Kernel Memory que libere la memoria, etc.
	// 6. ¡Súper Importante! Hay que avisarle a Memoria que destruya las estructuras de este PID [cite: 232]
	t_paquete *paquete_fin = crear_paquete(FINALIZAR_PROCESO); // O el opcode que uses para esto
	agregar_a_paquete(paquete_fin, &pid, sizeof(int));

	enviar_paquete(paquete_fin, conexion_kernel_memory);

	eliminar_paquete(paquete_fin);

	pthread_mutex_lock(&mutex_lista_procesos);
	remover_proceso_de_lista_por_pid(lista_procesos, proceso_terminado->pid);
	pthread_mutex_unlock(&mutex_lista_procesos);

	destruir_proceso(proceso_terminado);

	// como se libero espacio des-suspendo procesos.
	pthread_mutex_lock(&mutex_estado_susp_ready);
	indice_des_suspension = 0;
	pthread_mutex_unlock(&mutex_estado_susp_ready);

	evaluar_des_suspension();
}

void terminar_proceso_segfault(int pid, int id_cpu, t_list *paquete)
{
	// Usamos el paquete que recibimos por parámetro, solo lo liberamos
	list_destroy_and_destroy_elements(paquete, free);

	// Liberamos la CPU
	t_proceso *proceso_terminado = liberar_cpu_y_obtener_proceso(id_cpu);

	// 3. Avisamos que hay una CPU libre de nuevo para el PCP
	sem_post(&sem_cpus_libres);

	// 4. Lógica de EXIT
	proceso_terminado->estado = ESTADO_EXIT;
	log_info(logger, "## (%d) Pasa del estado EXEC al estado EXIT", proceso_terminado->pid);
	log_info(logger, "## (%d) finalizó su ejecución con motivo de SEG_FAULT", proceso_terminado->pid);

	// Faltaría avisarle al Kernel Memory que libere la memoria, etc.
	// 6. ¡Súper Importante! Hay que avisarle a Memoria que destruya las estructuras de este PID [cite: 232]
	t_paquete *paquete_fin = crear_paquete(FINALIZAR_PROCESO); // O el opcode que uses para esto
	agregar_a_paquete(paquete_fin, &pid, sizeof(int));

	enviar_paquete(paquete_fin, conexion_kernel_memory);

	eliminar_paquete(paquete_fin);

	pthread_mutex_lock(&mutex_lista_procesos);
	remover_proceso_de_lista_por_pid(lista_procesos, proceso_terminado->pid);
	pthread_mutex_unlock(&mutex_lista_procesos);

	destruir_proceso(proceso_terminado);

	// como se libero espacio des-suspendo procesos.
	pthread_mutex_lock(&mutex_estado_susp_ready);
	indice_des_suspension = 0;
	pthread_mutex_unlock(&mutex_estado_susp_ready);

	evaluar_des_suspension();
}

void encolar_en_ready(t_proceso *proceso, bool al_principio)
{
	pthread_mutex_lock(&mutex_estado_ready);

	if (strcmp(algoritmo_planificacion, "CMN") == 0)
	{
		if (proceso->prioridad >= 0 && proceso->prioridad < cantidad_colas_cmn)
		{
			if (al_principio)
			{
				list_add_in_index(colas_cmn[proceso->prioridad], 0, proceso);
			}
			else
			{
				list_add(colas_cmn[proceso->prioridad], proceso);
			}
		}
		else
		{
			log_error(logger, "Proceso PID %d descartado: Prioridad %d fuera de rango.", proceso->pid, proceso->prioridad);
			pthread_mutex_unlock(&mutex_estado_ready);
			return;
		}
	}
	else
	{
		if (al_principio)
		{
			list_add_in_index(estado_ready, 0, proceso);
		}
		else
		{
			list_add(estado_ready, proceso);
		}
	}

	pthread_mutex_unlock(&mutex_estado_ready);

	// --- LÓGICA DE DESALOJO ENTRE COLAS (PREEMPTION) ---
	if (strcmp(algoritmo_planificacion, "CMN") == 0 && desalojo_habilitado && !al_principio)
	{
		pthread_mutex_lock(&mutex_lista_cpu);
		conexion_cpu *cpu_a_desalojar = NULL;

		// Buscamos la CPU ejecutando el proceso de menor jerarquía (numéricamente mayor)
		for (int i = 0; i < list_size(lista_conexiones_cpu); i++)
		{
			conexion_cpu *cpu = list_get(lista_conexiones_cpu, i);
			if (cpu->ocupada && cpu->proceso_actual != NULL && !cpu->esperando_respuesta_memoria)
			{
				if (cpu->proceso_actual->prioridad > proceso->prioridad)
				{
					if (cpu_a_desalojar == NULL || cpu->proceso_actual->prioridad > cpu_a_desalojar->proceso_actual->prioridad)
					{
						cpu_a_desalojar = cpu;
					}
				}
			}
		}

		if (cpu_a_desalojar != NULL)
		{
			log_info(logger, "## (%d) Prioridad: %d - Desalojado por cola más prioritaria por el proceso %d con prioridad %d",
					 cpu_a_desalojar->proceso_actual->pid, cpu_a_desalojar->proceso_actual->prioridad,
					 proceso->pid, proceso->prioridad);

			t_paquete *paquete_int = crear_paquete(INTERRUPCION);
			agregar_a_paquete(paquete_int, &(cpu_a_desalojar->proceso_actual->pid), sizeof(int));
			op_code motivo = DESALOJO_POR_PRIORIDAD;
			agregar_a_paquete(paquete_int, &motivo, sizeof(op_code));

			enviar_paquete(paquete_int, cpu_a_desalojar->conexion_int);
			eliminar_paquete(paquete_int);
		}
		pthread_mutex_unlock(&mutex_lista_cpu);
	}

	sem_post(&sem_ready); // Un solo campanazo universal
}